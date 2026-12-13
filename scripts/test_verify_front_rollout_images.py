from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from scripts import verify_front_rollout_images as verify


def uid(num):
    return f"00000000-1111-2222-3333-{num:012d}"


class RolloutImageTest(unittest.TestCase):
    def test_retired_predecessor_requires_empty_matching_lkg(self):
        config = dict(self.config, retired=True, maxSessions=0)
        previous = dict(imageRef=self.lkg, configSha='a' * 40, manifestSha='b' * 40, ociRevision='c' * 40)
        before = dict(previous, present=True, desired=0, ready=0, available=0, updated=0, unavailable=0,
                      primary=dict(apiVersion='apps/v1', kind='DaemonSet', namespace=config['namespace'], name=config['daemonSet']))
        plan = dict(degradedPredecessor=True, prewrite=before, lkg=previous)
        self.assertTrue(verify.valid_predecessor(config, plan))
        self.assertFalse(verify.valid_predecessor(self.config, plan))
        unready = dict(self.config, unready=True, maxSessions=0)
        self.assertTrue(verify.valid_predecessor(unready, plan))
        self.assertFalse(verify.valid_predecessor(unready, dict(plan, degradedPredecessor=False)))
        self.assertFalse(verify.valid_predecessor(unready, dict(plan, prewrite=dict(before, imageRef=self.candidate))))
        for change in (dict(ready=1), dict(desired=1), dict(imageRef=self.candidate), dict(primary={}), dict(present=False)):
            self.assertFalse(verify.valid_predecessor(config, dict(plan, prewrite=dict(before, **change))))

    component = "edge-client-front-fixture"
    revision = "a" * 40
    lkg = "registry.example/front@sha256:" + "b" * 64
    candidate = "registry.example/front@sha256:" + "c" * 64
    helper = "registry.example/helper@sha256:" + "d" * 64
    platform = "sha256:" + "e" * 64
    config = {"daemonSet": "standby", "daemonSetUID": uid(11), "daemonSetGeneration": 3, "namespace": "test-system", "node": "edge-test", "verifyImagesBeforeRoll": True}

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.receipt = {"component": self.component, "configSha": self.revision, "ociRevision": self.revision, "receiptDigest": "sha256:" + "f" * 64, "immutableRef": self.candidate, "platform": "linux/amd64", "platformManifestDigest": self.platform}
        self.prepared = {"component": self.component, "configSha": self.revision, "artifactDigest": self.receipt["receiptDigest"], "prewrite": {"uid": uid(11), "generation": 3}, "lkg": self.manifest("lkg.json", self.lkg), "forward": {**self.manifest("forward.json", self.candidate, self.helper), "ociRevision": self.revision}}
        self.write("artifact-receipt.json", self.receipt)
        self.write("execution-plan.json", self.prepared)
        self.pinned, self.tolerations = self.images()

    def write(self, name, data):
        raw = json.dumps(data, separators=(",", ":")).encode()
        (self.directory / name).write_bytes(raw + b"\n")
        return "sha256:" + sha256(raw).hexdigest()

    def manifest(self, path, edge, helper=None):
        containers = [{"name": "edge-front", "image": edge, "imagePullPolicy": "IfNotPresent"}]
        if helper:
            containers.append({"name": "diagnostic-renewer", "image": helper, "imagePullPolicy": "IfNotPresent"})
        spec = {"nodeSelector": {"kubernetes.io/hostname": self.config["node"]}, "containers": containers}
        digest = self.write(path, {"kind": "ComponentResourceSet", "items": [{"kind": "DaemonSet", "metadata": {"namespace": self.config["namespace"], "name": self.config["daemonSet"]}, "spec": {"template": {"spec": spec}}}]})
        return {"imageRef": edge, "manifestDigest": digest, "present": True}

    def images(self, config=None):
        return verify.images(config or self.config, self.directory, component=self.component, revision=self.revision)

    def test_includes_both_front_revisions_and_the_renewal_sidecar(self):
        self.assertEqual(self.pinned, {self.lkg: {self.lkg.split("@")[1]}, self.candidate: {self.candidate.split("@")[1], self.platform}, self.helper: {self.helper.split("@")[1]}})
        with self.assertRaisesRegex(ValueError, "opted-in"):
            self.images({**self.config, "verifyImagesBeforeRoll": False})

    def test_refuses_changed_predecessor_or_manifest(self):
        with self.assertRaisesRegex(ValueError, "not bound"):
            self.images({**self.config, "daemonSetGeneration": 4})
        self.manifest("lkg.json", self.candidate)
        with self.assertRaisesRegex(ValueError, "differs from the prepared"):
            self.images()

    def pod(self, declared):
        spec = deepcopy(declared["spec"]["template"]["spec"])
        spec["nodeName"] = self.config["node"]
        states = [{"name": c["name"], "imageID": self.platform if c["image"] == self.candidate else c["image"], "restartCount": 0, "state": {"terminated": {"exitCode": 0}}} for c in spec["containers"]]
        return {"metadata": {"uid": uid(3), "name": "test-pod", "namespace": self.config["namespace"], "labels": {verify.MARKER: "true"}, "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": verify.PREFIX + "test", "uid": uid(2), "controller": True}]}, "spec": spec, "status": {"phase": "Succeeded", "containerStatuses": states}}

    def test_rejects_wrong_node_owner_image_and_nonisolated_body(self):
        declared = verify.job(self.config, self.pinned, self.tolerations)
        self.assertNotIn("nodeName", declared["spec"]["template"]["spec"])
        candidate = self.pod(declared)
        args = (declared, self.config, verify.PREFIX + "test", uid(2), self.pinned)
        self.assertEqual(verify.result(candidate, *args), uid(3))
        for key, replacement in (("nodeName", "other"), ("volumes", [{"emptyDir": {}}]), ("automountServiceAccountToken", True)):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "isolated"):
                verify.result({**candidate, "spec": {**candidate["spec"], key: replacement}}, *args)
        stale = deepcopy(candidate)
        stale["status"]["containerStatuses"][0]["imageID"] = self.candidate
        with self.assertRaisesRegex(ValueError, "exact image"):
            verify.result(stale, *args)
        with self.assertRaisesRegex(ValueError, "different Job"):
            verify.result(candidate, declared, self.config, verify.PREFIX + "test", uid(8), self.pinned)
        terminating = deepcopy(candidate)
        terminating["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError, "terminating"):
            verify.result(terminating, *args)
        candidate["status"]["phase"] = "Pending"
        self.assertIsNone(verify.result(candidate, *args))

    def test_uses_stable_ready_node_and_does_not_recreate_on_timeout(self):
        created = []
        polls = []
        now = [0]
        node = {"metadata": {"uid": uid(1), "name": self.config["node"]}, "spec": {}, "status": {"nodeInfo": {"operatingSystem": "linux", "architecture": "amd64"}, "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "t0"}]}}

        def launch(declared):
            created.append(declared)
            return {**declared, "metadata": {**declared["metadata"], "uid": uid(2), "name": verify.PREFIX + "test"}}

        def observe(*args):
            polls.append(args)
            if args[1] == "node":
                return node
            self.assertIn("batch.kubernetes.io/controller-uid=" + uid(2), args)
            return {"items": [] if now[0] == 0 else [self.pod(created[-1])]}

        def advance(seconds):
            now[0] += seconds

        options = {"read_live": observe, "start": launch, "clock": lambda: now[0], "sleep": advance}
        self.assertEqual(verify.observe(self.config, self.pinned, self.tolerations, **options)["nodeUID"], uid(1))
        self.assertEqual(len(created), 1)
        self.assertGreater(created[0]["spec"]["activeDeadlineSeconds"], verify.DEADLINE)
        self.assertEqual(len(polls), 4)
        now[0] = 0
        with self.assertRaisesRegex(ValueError, "before the release deadline: no check Pod observed"):
            verify.observe(self.config, self.pinned, self.tolerations, **{**options, "sleep": lambda _: advance(verify.DEADLINE)})
        self.assertEqual(len(created), 2)

        node["status"]["conditions"][0]["status"] = "False"
        with self.assertRaisesRegex(ValueError, "not Ready"):
            verify.observe(self.config, self.pinned, self.tolerations, **options)
        self.assertEqual(len(created), 2)

    def test_late_poll_cannot_accept_success_or_erase_the_last_waiting_stage(self):
        now = 0
        polls = 0
        node = {"metadata": {"uid": uid(1), "name": self.config["node"]}, "spec": {}, "status": {"nodeInfo": {"operatingSystem": "linux", "architecture": "amd64"}, "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "t0"}]}}
        declared = verify.job(self.config, self.pinned, self.tolerations)

        def read(*args):
            nonlocal polls, now
            if args[1] == "node":
                return node
            if args[1] == "events":
                raise subprocess.TimeoutExpired("kubectl", 12)
            polls += 1
            pod = self.pod(declared)
            if polls == 1:
                pod["status"] = {"phase": "Pending", "containerStatuses": [{"name": "check-0", "state": {"waiting": {"reason": "ImagePullBackOff"}}}]}
            else:
                now = verify.DEADLINE
            return {"items": [pod]}

        with self.assertRaisesRegex(ValueError, "before the release deadline: check-0: image pull backoff"):
            verify.observe(self.config, self.pinned, self.tolerations, read_live=read, start=lambda body: {**body, "metadata": {**body["metadata"], "uid": uid(2), "name": verify.PREFIX + "test"}}, clock=lambda: now, sleep=lambda _: None)
        self.assertEqual(polls, 2)

    def test_reports_only_normalized_check_status_without_raw_details(self):
        declared = verify.job(self.config, self.pinned, self.tolerations)
        pod = self.pod(declared)
        pod["status"] = {"phase": "Pending", "containerStatuses": [{"name": "check-0", "state": {"waiting": {"reason": "ImagePullBackOff", "message": "private details"}}}, {"name": "check-1", "state": {"waiting": {"reason": "private unknown status"}}}, {"name": "arbitrary", "state": {"waiting": {"reason": "ErrImagePull"}}}]}
        self.assertEqual(verify.pending_stage(pod, declared), "check-0: image pull backoff, check-1: unclassified wait")
        pod["spec"].pop("nodeName")
        pod["status"]["conditions"] = [{"type": "PodScheduled", "status": "False", "reason": "Unschedulable", "message": "private placement details"}]
        self.assertEqual(verify.pending_stage(pod, declared), "Pod unschedulable")

    def test_pull_diagnosis_records_only_categories_from_the_exact_pod_and_container(self):
        declared = verify.job(self.config, self.pinned, self.tolerations)
        pod = self.pod(declared)
        event = {"type": "Warning", "reason": "Failed", "source": {"component": "kubelet", "host": self.config["node"]}, "involvedObject": {"kind": "Pod", "name": "test-pod", "namespace": self.config["namespace"], "uid": uid(3), "fieldPath": "spec.containers{check-1}"}, "message": 'Failed to pull image "registry.example/image": lookup private.example: no such host'}
        other_uid = deepcopy(event)
        other_uid["involvedObject"]["uid"] = uid(4)
        other_uid["message"] = 'Failed to pull image "registry.example/image": no space left on device'
        other_node = {**event, "source": {**event["source"], "host": "other"}}
        other_container = deepcopy(event)
        other_container["involvedObject"]["fieldPath"] = "spec.containers{check-0}"
        unrelated = {**event, "message": "Failed to start container: no space left on device"}

        def read(*args):
            self.assertEqual(args, ("get", "events", "-n", self.config["namespace"], "--field-selector", "involvedObject.uid=" + uid(3) + ",reason=Failed", "-o", "json"))
            return {"items": [other_uid, other_node, other_container, unrelated, event]}

        self.assertEqual(verify.pull_event_causes(pod, {"check-1"}, read), {"check-1": {"registry DNS"}})

    def test_timeout_retains_first_pull_error_after_backoff_and_pod_disappearance(self):
        now = 0
        node = {"metadata": {"uid": uid(1), "name": self.config["node"]}, "spec": {}, "status": {"nodeInfo": {"operatingSystem": "linux", "architecture": "amd64"}, "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "t0"}]}}
        declared = verify.job(self.config, self.pinned, self.tolerations)

        def read(*args):
            if args[1] == "node":
                return node
            self.assertEqual(args[1], "pods")
            if now > 2:
                return {"items": []}
            pod = self.pod(declared)
            waiting = ({"reason": "ErrImagePull", "message": "failed to extract layer: no space left on device; private"}
                       if now == 0 else {"reason": "ImagePullBackOff", "message": "retrying"})
            pod["status"] = {"phase": "Pending", "containerStatuses": [{"name": "check-1", "state": {"waiting": waiting}}]}
            return {"items": [pod]}

        def sleep(seconds):
            nonlocal now
            now += verify.DEADLINE if now > 2 else seconds

        with self.assertRaisesRegex(verify.ImageCheckTimeout, r"check-1: image pull backoff \(node storage\)") as error:
            verify.observe(self.config, self.pinned, self.tolerations, read_live=read, start=lambda body: {**body, "metadata": {**body["metadata"], "uid": uid(2), "name": verify.PREFIX + "test"}}, clock=lambda: now, sleep=sleep)
        self.assertEqual(error.exception.evidence["result"], "unverified")
        self.assertEqual(error.exception.evidence["podUID"], uid(3))
        self.assertEqual(error.exception.evidence["checks"][1], {"name": "check-1", "image": self.candidate, "pullCauses": ["node storage"]})
        self.assertNotIn("private", json.dumps(error.exception.evidence))
