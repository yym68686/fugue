import copy
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from scripts import front_activation_witness as witness
from scripts import replace_front_executor as replacement
from scripts.test_replace_front_executor import probe_fixture


OLD = "00000000-0000-4000-8000-000000000001"
NEW = "00000000-0000-4000-8000-000000000002"
JOB = "00000000-0000-4000-8000-000000000003"
JOB_NAME = witness.JOB_PREFIX + "test1"


def fixtures():
    config, _, _, _ = probe_fixture()
    config.update(candidateAuthority=replacement.SERVING_READ_ONLY, activationEvidence=replacement.NODE_LOCAL_ACTIVATION)
    profile = config["observation"]

    def pod(uid, pin):
        image = "registry.example.test/edge@sha256:" + pin * 64
        return {
            "metadata": {"name": "front-" + pin, "uid": uid, "namespace": profile["namespace"]},
            "spec": {"nodeName": profile["node"], "containers": [{"name": "edge-front", "image": image,
                     "volumeMounts": [{"name": "activation", "mountPath": witness.DIRECTORY, "readOnly": True}]}],
                     "volumes": [{"name": "activation", "hostPath": {
                         "path": "/var/lib/fugue/edge-owned/" + profile["group"] + "/front", "type": "Directory"}}]},
            "status": {"containerStatuses": [{"name": "edge-front", "containerID": "containerd://" + pin,
                       "restartCount": 1, "imageID": image, "state": {"running": {"startedAt": "2026-11-01T00:00:00Z"}}}]},
        }

    old, candidate = pod(OLD, "a"), pod(NEW, "b")
    job = witness.job(profile, old, candidate)
    activation = {"schema": "edge-front-group-activation/v1", "edge_group_id": profile["group"], "generation": 2,
                  "active_slot": "a", "previous_slot": "b", "bundle_generation": "test-bundle",
                  "worker_source_commit": "e" * 40, "worker_image_digest": "sha256:" + "f" * 64,
                  "authority": "edge-control", "operation": "promote", "reason": "Test activated bundle",
                  "updated_at": "2026-11-01T00:00:00Z"}
    reader = {"metadata": {"namespace": profile["namespace"], "labels": {witness.LABEL: "true"},
                           "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": JOB_NAME,
                                                "uid": JOB, "controller": True}]},
              "spec": copy.deepcopy(job["spec"]["template"]["spec"]), "status": {"phase": "Succeeded",
                         "containerStatuses": [{"name": witness.CONTAINER, "restartCount": 0,
                           "imageID": candidate["spec"]["containers"][0]["image"],
                           "state": {"terminated": {"exitCode": 0, "message": json.dumps(activation)}}}]}}
    return config, old, candidate, reader, activation


class ActivationWitnessTest(unittest.TestCase):
    def test_exact_reference_file_and_fixed_nonserving_container(self):
        config, old, candidate, _, _ = fixtures()
        profile = config["observation"]
        job = witness.job(profile, old, candidate)
        self.assertEqual(job["kind"], "Job")
        self.assertEqual(job["spec"]["backoffLimit"], 0)
        self.assertEqual(job["spec"]["activeDeadlineSeconds"], witness.JOB_DEADLINE_SECONDS)
        self.assertLess(witness.JOB_DEADLINE_SECONDS, witness.OBSERVATION_DEADLINE_SECONDS)
        self.assertEqual(job["spec"]["ttlSecondsAfterFinished"], 120)
        pod = job["spec"]["template"]["spec"]
        self.assertEqual(pod["nodeName"], profile["node"])
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertEqual(pod["volumes"], [{"name": "activation", "hostPath": {
            "path": "/var/lib/fugue/edge-owned/group-a/front/activation.json", "type": "File"}}])
        container = pod["containers"][0]
        self.assertTrue(container["volumeMounts"][0]["readOnly"])
        self.assertEqual(container["imagePullPolicy"], "Never")
        self.assertEqual(container["image"], candidate["spec"]["containers"][0]["image"])
        self.assertNotIn("ports", container)
        self.assertNotIn("env", container)
        self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])

    def test_fail_closed_on_different_node_mount_or_running_image(self):
        config, old, candidate, _, _ = fixtures()
        profile = config["observation"]
        for fault in ("node", "uid", "writable", "subpath", "unexpected path", "image"):
            modified = copy.deepcopy(old)
            spec, metadata = modified["spec"], modified["metadata"]
            mount = spec["containers"][0]["volumeMounts"][0]
            if fault == "node":
                spec["nodeName"] = "node-b"
            if fault == "uid":
                metadata["uid"] = NEW
            if fault == "writable":
                mount["readOnly"] = False
            if fault == "subpath":
                mount["subPath"] = "a"
            if fault == "unexpected path":
                spec["volumes"][0]["hostPath"]["path"] = "/another/dir"
            if fault == "image":
                modified["status"]["containerStatuses"][0]["imageID"] = candidate["spec"]["containers"][0]["image"]
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                witness.job(profile, modified, candidate)

    def test_only_the_exact_completed_job_can_supply_valid_disk_evidence(self):
        config, old, candidate, reader, activation = fixtures()
        declared = witness.job(config["observation"], old, candidate)
        self.assertEqual(witness.evidence(reader, declared, JOB_NAME, JOB), activation)
        for fault in ("owner", "owner name", "restart", "exit", "injected token", "sidecar", "duplicate", "partial", "oversize", "wrong type"):
            changed = copy.deepcopy(reader)
            terminated = changed["status"]["containerStatuses"][0]["state"]["terminated"]
            if fault == "owner":
                changed["metadata"]["ownerReferences"][0]["uid"] = OLD
            if fault == "owner name":
                changed["metadata"]["ownerReferences"][0]["name"] = "different-job"
            if fault == "restart":
                changed["status"]["containerStatuses"][0]["restartCount"] = 1
            if fault == "exit":
                terminated["exitCode"] = 1
            if fault == "injected token":
                changed["spec"]["automountServiceAccountToken"] = True
            if fault == "sidecar":
                changed["spec"]["containers"].append({"name": "other"})
            if fault == "duplicate":
                terminated["message"] = '{"generation":1,' + terminated["message"][1:]
            if fault == "partial":
                terminated["message"] = '{"generation":2'
            if fault == "oversize":
                terminated["message"] = " " * witness.MAX_BYTES + terminated["message"]
            if fault == "wrong type":
                terminated["message"] = json.dumps(dict(activation, generation=True))
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                witness.evidence(changed, declared, JOB_NAME, JOB)

    def test_pending_pod_cannot_supply_evidence_and_expired_pod_is_distinguished(self):
        config, old, candidate, reader, _ = fixtures()
        declared = witness.job(config["observation"], old, candidate)
        reader["status"] = {"phase": "Pending"}
        self.assertIsNone(witness.evidence(reader, declared, JOB_NAME, JOB))
        reader["metadata"]["deletionTimestamp"] = "2026-11-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError, "deleted before its result could be verified"):
            witness.evidence(reader, declared, JOB_NAME, JOB)

    def test_capture_uses_job_uid_and_requires_both_processes_to_agree(self):
        config, old, candidate, reader, activation = fixtures()
        profile = config["observation"]
        created = SimpleNamespace(stdout=json.dumps({"metadata": {
            "uid": JOB, "name": JOB_NAME, "namespace": profile["namespace"], "labels": {witness.LABEL: "true"}}}))
        with patch.object(witness.subprocess, "run", return_value=created) as run, \
                patch.object(witness.front, "read", return_value={"items": [reader]}) as read, \
                patch.object(witness.front, "require_activation_ready") as ready, \
                patch.object(witness.front, "pod", side_effect=[old, candidate, old, old]):
            self.assertEqual(witness.capture(profile, old, candidate), activation)
            self.assertEqual([call.args[1] for call in ready.call_args_list], [old, candidate])
            self.assertIn("batch.kubernetes.io/controller-uid=" + JOB, read.call_args.args)
            self.assertEqual(run.call_args.args[0][:2], ["kubectl", "create"])
            with self.assertRaisesRegex(ValueError, "process changed"):
                witness.capture(profile, old, candidate)
            ready.side_effect = ValueError("readiness disagrees with disk")
            with self.assertRaisesRegex(ValueError, "disagrees with disk"):
                witness.capture(profile, old, candidate)

    def test_observation_rejects_a_new_activation_between_otherwise_valid_snapshots(self):
        config, old, candidate, _, activation = fixtures()
        capture = witness.fixed_activation_capture()
        with patch.object(witness, "capture", side_effect=[activation, activation, dict(activation, generation=3)]):
            for _ in range(2):
                self.assertEqual(capture(config["observation"], old, candidate), activation)
            with self.assertRaisesRegex(ValueError, "changed across probe observation samples"):
                capture(config["observation"], old, candidate)

    def test_opt_in_only_for_non_serving_probe_follow(self):
        config, old, candidate, _, activation = fixtures()
        replacement.validate(config)
        with patch.object(witness, "capture", return_value=activation) as capture, \
                patch.object(witness.front, "state") as legacy:
            self.assertEqual(replacement.compare_activation(config, old, candidate), activation)
            capture.assert_called_once_with(config["observation"], old, candidate)
            legacy.assert_not_called()
        for changed in (dict(config, candidateAuthority="node-worker-v1"),
                        dict(config, activationEvidence="readyz"),
                        dict(config, observation=dict(config["observation"], samples=6))):
            with self.assertRaises(ValueError):
                replacement.validate(changed)
