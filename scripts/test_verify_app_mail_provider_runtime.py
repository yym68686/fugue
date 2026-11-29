import copy
import json
import unittest
from unittest.mock import Mock

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_app_mail_provider_runtime import APP_LABEL, SELECT_BUILD_DIGESTS, observe_provider_runtime


DIGEST = "sha256:" + "a" * 64
IMAGE = "registry.example.test:5000/fixture/mail@" + DIGEST
SOURCE = {
    "id": "app_fixture", "tenant": "tenant_fixture", "image": IMAGE,
    "revision": "b" * 40, "repository": "https://github.com/example/fixture",
    "sourceImage": "registry-build.example.test:5000/fixture/mail@" + DIGEST,
}


def owner(kind, uid):
    return {"kind": kind, "uid": uid, "controller": True}


class ProviderRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.provision.identity_sql.return_value = "SELECT 1;"
        self.provision.sql.return_value = "1\n" + json.dumps(SOURCE)
        containers = [{"name": "application", "image": IMAGE}]
        self.objects = {
            "deployments": [{
                "metadata": {"uid": "deployment-uid", "generation": 7,
                             "labels": {APP_LABEL: SOURCE["id"]}},
                "spec": {"replicas": 1, "template": {"spec": {"containers": containers}}},
                "status": dict(observedGeneration=7, replicas=1, readyReplicas=1,
                               updatedReplicas=1, availableReplicas=1),
            }],
            "replicasets": [{
                "metadata": {"uid": "replicaset-uid",
                             "ownerReferences": [owner("Deployment", "deployment-uid")]},
            }],
            "pods": [{
                "metadata": {"uid": "pod-uid",
                             "ownerReferences": [owner("ReplicaSet", "replicaset-uid")]},
                "spec": {"containers": containers},
                "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}],
                           "containerStatuses": [{"name": "application", "ready": True,
                                                  "imageID": IMAGE}]},
            }],
        }

        def read(verb, kind, *args):
            self.assertEqual(verb, "get")
            self.assertEqual(args, ("--namespace", "fg-tenant-fixture",
                                    "-l", f"{APP_LABEL}={SOURCE['id']}", "-o", "json"))
            return json.dumps({"items": self.objects[kind]})

        self.provision.kube.side_effect = read

    def test_binds_running_digest_without_returning_workload_details(self):
        evidence, witness = observe_provider_runtime(self.provision, "primary")
        self.assertEqual(evidence, dict(repository=SOURCE["repository"], revision=SOURCE["revision"],
                                       imageDigest=DIGEST, imageEvidence="digest-pinned-reference", readyPods=1))
        self.assertEqual(witness["deployment-uid"][1], ["pod-uid"])
        for call in self.provision.sql.call_args_list:
            self.assertIn("BEGIN READ ONLY;", call.args[1])
            self.assertNotIn("spec_json,", call.args[1])

    def test_observation_binds_a_tagged_workload_using_verified_build_receipt(self):
        image = "registry.example.test:5000/fixture/mail:build"
        source = dict(SOURCE, image=image, sourceImage="registry-build.example.test:5000/fixture/mail:build")
        self.objects["pods"][0]["spec"]["containers"][0]["image"] = image
        self.objects["pods"][0]["status"]["containerStatuses"][0]["imageID"] = "containerd://" + DIGEST

        def postgres(_primary, query):
            return "1\n" + json.dumps([DIGEST] if SELECT_BUILD_DIGESTS in query else source)

        self.provision.sql.side_effect = postgres
        result, _ = observe_provider_runtime(self.provision, "primary", allow_build_receipt=True)
        self.assertEqual((result["imageDigest"], result["imageEvidence"]), (DIGEST, "verified-build-receipt"))
        with self.assertRaisesRegex(ProvisionError, "no immutable image reference"):
            observe_provider_runtime(self.provision, "primary")
        self.objects["pods"][0]["status"]["containerStatuses"][0]["imageID"] = "containerd://sha256:" + "d" * 64
        with self.assertRaisesRegex(ProvisionError, "bound image digest"):
            observe_provider_runtime(self.provision, "primary", allow_build_receipt=True)

    def test_observation_rejects_a_missing_or_conflicting_build_receipt(self):
        source = dict(SOURCE, sourceImage="registry-build.example.test:5000/fixture/mail:build")
        for receipts in ([], [DIGEST, "sha256:" + "e" * 64], ["sha256:" + "e" * 64]):
            with self.subTest(receipts=receipts):
                self.provision.sql.side_effect = ["1\n" + json.dumps(source), "1\n" + json.dumps(receipts)]
                with self.assertRaisesRegex(ProvisionError, "no unambiguous verified build receipt"):
                    observe_provider_runtime(self.provision, "primary", allow_build_receipt=True)

    def test_rejects_unbound_old_and_unready_pods(self):
        pristine = copy.deepcopy(self.objects)
        for mutation, expected_message in (
            (lambda pod: pod["metadata"].update(ownerReferences=[]), "unbound provider Pod"),
            (lambda pod: pod["status"]["containerStatuses"][0].update(imageID="sha256:" + "c" * 64),
             "bound image digest"),
            (lambda pod: pod["metadata"].update(deletionTimestamp="now"), "bound image digest"),
        ):
            with self.subTest(reason=expected_message):
                self.objects = copy.deepcopy(pristine)
                mutation(self.objects["pods"][0])
                with self.assertRaisesRegex(ProvisionError, expected_message):
                    observe_provider_runtime(self.provision, "primary")

    def test_rejects_mutable_mismatched_or_changed_source(self):
        for changes, expected_message in (
            ({"image": "registry.example.test/fixture/mail:latest"}, "workload has no immutable image"),
            ({"image": "registry.example.test:5000/fixture/mail:latest"}, "workload has no immutable image"),
            ({"image": "registry.example.test:bad/fixture/mail@" + DIGEST}, "workload has no immutable image"),
            ({"sourceImage": "registry.example.test/fixture/mail:latest"}, "build has no immutable image"),
            ({"revision": None}, "no full Git source revision"),
            ({"repository": None}, "no canonical GitHub source repository"),
            ({"sourceImage": IMAGE.replace("a" * 64, "c" * 64)}, "digests differ"),
        ):
            with self.subTest(reason=expected_message):
                self.provision.sql.return_value = "1\n" + json.dumps({**SOURCE, **changes})
                with self.assertRaisesRegex(ProvisionError, expected_message):
                    observe_provider_runtime(self.provision, "primary")
        self.provision.sql.side_effect = [
            "1\n" + json.dumps(SOURCE),
            "1\n" + json.dumps({**SOURCE, "revision": "c" * 40}),
        ]
        with self.assertRaisesRegex(ProvisionError, "source changed"):
            observe_provider_runtime(self.provision, "primary")

    def test_reports_all_missing_witnesses_without_raw_values(self):
        self.provision.sql.return_value = "1\n" + json.dumps(
            dict(SOURCE, repository="private-value", revision=None, image=None, sourceImage=None))
        with self.assertRaises(ProvisionError) as result:
            observe_provider_runtime(self.provision, "primary")
        message = str(result.exception)
        for detail in ("source repository", "source revision", "build has no immutable image",
                       "workload has no immutable image"):
            self.assertIn(detail, message)
        self.assertNotIn("private-value", message)
