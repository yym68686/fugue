import base64
from copy import deepcopy
import datetime
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from scripts import platform_acme_signer
from scripts import publish_platform_acme_lease as publisher


class PublisherTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.home = Path(temporary.name) / "signer"
        public = platform_acme_signer.provision(self.home, 1)
        self.item = {"workload": "dns-fixture", "workload_uid": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                     "node_uid": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "address": "1.1.1.1",
                     "port": 53, "revision": "a" * 40, "image": "example.test/dns@sha256:" + "b" * 64,
                     "config_map": "acme-fixture"}
        self.config = {"schema": "fugue.platform-acme-readers/v1", "namespace": "test",
                       "namespace_uid": "cccccccc-cccc-cccc-cccc-cccccccccccc", "zone": "example.test",
                       "public_key": public, "signer_generation": 1, "readers": [self.item]}
        self.renewal = {"namespace": "test", "namespace_uid": self.config["namespace_uid"],
                        "domain": "example.test", "authorities": [self.item["address"]]}

    def receipt(self, seconds):
        return {"pod_uid": "pod", "pod_ip": "10.10.0.1", "release_id": "release_a",
                "parent_hash": "sha256:" + "c" * 64, "fence": 9,
                "valid_until": datetime.datetime.fromtimestamp(time.time() + seconds, datetime.timezone.utc).isoformat()}

    def test_declaration_requires_the_exact_authority_and_key(self):
        self.assertEqual(publisher.validate_config(self.config, self.renewal), self.config)
        for edit in ({"zone": "other.test"}, {"signer_generation": True}, {"readers": [self.item, self.item]},
                     {"readers": [{**self.item, "address": "127.0.0.1"}]}, {"public_key": "A" * 40}):
            with self.assertRaises(ValueError):
                publisher.validate_config({**self.config, **edit}, self.renewal)
        with self.assertRaises(ValueError):
            publisher.validate_config(self.config, self.renewal, active=True)
        active = {**self.config, "readers": [{**self.item, "public_service": "dns-public",
                   "public_service_uid": "dddddddd-dddd-dddd-dddd-dddddddddddd"}]}
        self.assertEqual(publisher.validate_config(active, self.renewal, active=True), active)

    def test_publish_uses_verified_predecessor_and_checks_current_release(self):
        receipt = self.receipt(150)
        timeline = []
        def emit(config, item, owner, envelope):
            timeline.append("project")
            self.assertEqual(item, self.item)
            self.assertTrue(owner.startswith("sha256:"))
            platform_acme_signer.check_signature(config["public_key"], envelope)
            lease = json.loads(base64.b64decode(json.loads(envelope)["payload"]))
            self.assertEqual(lease["release_id"], receipt["release_id"])
            self.assertEqual(lease["parent_hash"], receipt["parent_hash"])
            self.assertEqual(lease["fence"], receipt["fence"])
            self.assertLessEqual(lease["expires_unix"], datetime.datetime.fromisoformat(receipt["valid_until"]).timestamp())
        with patch.object(publisher, "reader", return_value=receipt), patch.object(publisher, "project", side_effect=emit):
            self.assertEqual(publisher.project_all(self.config, self.home, ["A" * 43], "verifier",
                                                    fence_release=lambda: timeline.append("fence"),
                                                    require_unselected=True), [receipt])
        self.assertEqual(timeline, ["fence", "fence", "project"])

    def test_diagnostic_reader_pin_and_projection_are_exact(self):
        helper = "example.test/helper@sha256:" + "c" * 64
        item = {**self.item, "diagnostic_renewer_image": helper}
        config = {**self.config, "readers": [item]}
        self.assertEqual(publisher.validate_config(config, self.renewal), config)
        for bad in (None, 4, "example.test/helper:latest"):
            with self.assertRaisesRegex(ValueError, "exact ACME reader identity"):
                publisher.validate_config({**config, "readers": [{**item, "diagnostic_renewer_image": bad}]}, self.renewal)
        spec = {"containers": [
            {"name": "dns", "image": item["image"], "volumeMounts": [
                {"name": "lease", "mountPath": publisher.FILE.rsplit("/", 1)[0], "readOnly": True}]},
            {"name": "diagnostic-renewer", "image": helper, "securityContext": {"allowPrivilegeEscalation": False}},
        ], "volumes": [{"name": "lease", "configMap": {"name": item["config_map"]}}]}
        workload = {"spec": {"template": {"spec": spec}}}
        pod = {"spec": deepcopy(spec), "status": {"containerStatuses": [
            {"name": "dns", "imageID": item["image"], "ready": True, "containerID": "fixture-dns"},
            {"name": "diagnostic-renewer", "imageID": "docker-pullable://" + helper,
             "ready": True, "containerID": "fixture-helper"}]}}
        publisher.verify_diagnostic_renewer(workload, pod, item)
        for mutate in (
            lambda obj: obj["spec"]["containers"][1].update(volumeMounts=[{"name": "lease", "mountPath": "/lease"}]),
            lambda obj: obj["spec"]["volumes"].append(
                {"name": "alias", "projected": {"sources": [{"configMap": {"name": item["config_map"]}}]}}),
            lambda obj: obj["spec"]["containers"][1].update(ports=[{"containerPort": 9443}]),
            lambda obj: obj["spec"]["containers"][1].update(image=item["image"]),
            lambda obj: obj["status"]["containerStatuses"][1].update(ready=False),
            lambda obj: obj["status"]["containerStatuses"][1].update(imageID=item["image"]),
        ):
            invalid = deepcopy(pod)
            mutate(invalid)
            with self.assertRaises(ValueError):
                publisher.verify_diagnostic_renewer(workload, invalid, item)

    def test_failed_window_or_current_release_never_writes(self):
        for receipt, fence in ((self.receipt(30), lambda: None), (self.receipt(150), self.reject)):
            with patch.object(publisher, "reader", return_value=receipt), patch.object(publisher, "project") as project:
                with self.assertRaises(ValueError):
                    publisher.project_all(self.config, self.home, ["A" * 43], "verifier", fence_release=fence,
                                          require_unselected=True)
                project.assert_not_called()

    @staticmethod
    def reject():
        raise ValueError("release changed")

    def test_projection_updates_use_uid_and_resource_version_with_readback(self):
        prior = {"metadata": {"uid": "stable", "resourceVersion": "93"}, "data": {}}
        live = {"metadata": {"uid": "stable"}, "data": {publisher.KEY: "envelope"}}
        with patch.object(publisher, "config_map", side_effect=[prior, live]), patch.object(publisher.transport, "kubectl") as kube:
            publisher.project(self.config, self.item, "owner", "envelope")
            body = json.loads(kube.call_args.kwargs["body"])
            self.assertEqual(body[:2], [
                {"op": "test", "path": "/metadata/uid", "value": "stable"},
                {"op": "test", "path": "/metadata/resourceVersion", "value": "93"},
            ])
        with patch.object(publisher, "config_map", side_effect=[prior, {**live, "metadata": {"uid": "changed"}}]), \
                patch.object(publisher.transport, "kubectl"):
            with self.assertRaisesRegex(ValueError, "CAS readback"):
                publisher.project(self.config, self.item, "owner", "envelope")
