import json
import subprocess
import unittest
from unittest.mock import patch

from scripts.observe_api_release_identity import (
    IncompleteIdentity, ObservationError, get, guardian_recovery_stage, read_guardian_recovery_stage, snapshot,
)


class APIReleaseIdentityTests(unittest.TestCase):
    def test_guardian_diagnostics_use_only_an_allowlisted_stage_for_api_recovery(self):
        prefix = "2026/12/03 01:30:00 release guardian reconcile api/global: reconcile committed release monitor: "
        logs = (prefix + "Guardian adopt-committed-monitor result is unknown: Deployment does not prove the exact "
                "in-place successor; private-fixture\n" + prefix.replace("api/global", "controller/global") +
                "Guardian Deployment fence changed before monitor activation\n")
        self.assertEqual("successor_identity", guardian_recovery_stage(logs))
        self.assertEqual("unclassified", guardian_recovery_stage(logs + prefix + "new detail: private-fixture"))
        self.assertEqual("no_recent_attempt", guardian_recovery_stage("private-fixture"))

    def test_guardian_log_read_is_bounded_and_drops_errors(self):
        result = subprocess.CompletedProcess([], 1, "private-stdout", "private-stderr")
        with patch("subprocess.run", return_value=result) as run:
            self.assertEqual("read_unavailable", read_guardian_recovery_stage())
        self.assertIn("--limit-bytes=262144", run.call_args.args[0])
        self.assertEqual(15, run.call_args.kwargs["timeout"])

    def fixture(self, *, drift=False, move=False):
        stable, desired = ("sha256:" + char * 64 for char in "ab")
        manifest_digest = "sha256:" + "c" * 64
        old_rev, new_rev = (char * 40 for char in "12")
        image = "ghcr.io/yym68686/fugue-api@" + stable
        stable_name = "fugue-release-record-api-" + stable[7:23]
        candidate_name = "fugue-guardian-record-api-global-" + desired[7:23]

        def meta(name, uid, owner=None):
            result = {"name": name, "uid": uid, "resourceVersion": "1"}
            if owner is not None:
                result["ownerReferences"] = [{"uid": owner, "controller": True}]
            return result

        def cm(name, data, immutable=False):
            return {"metadata": meta(name, name), "data": data, "immutable": immutable}

        deploy_name = "fugue-fugue-api"
        api = {"name": "api", "image": image, "env": [{"name": "TOKEN", "value": "private-fixture"}]}
        deployment = {
            "metadata": {**meta(deploy_name, "deployment"), "generation": 5,
                         "annotations": {"fugue.pro/production-config-sha": old_rev}},
            "spec": {"template": {"metadata": {"annotations": {"fugue.pro/oci-revision": new_rev if drift else old_rev}},
                                  "spec": {"containers": [api]}}},
            "status": {"readyReplicas": 1, "observedGeneration": 5},
        }
        monitor_name = "fugue-release-monitor-api"
        desired_name = "fugue-desired-release-api-global"
        status_name = "fugue-release-status-api-global"
        objects = {
            ("deployment", deploy_name): deployment,
            ("configmap", monitor_name): cm(monitor_name, {"recordName": stable_name,
                "state.json": json.dumps({"recordDigest": stable})}),
            ("configmap", desired_name): cm(desired_name, {"desired.json": json.dumps({"recordDigest": desired})}),
            ("configmap", status_name): cm(status_name, {"status.json": json.dumps({
                "component": "api", "group": "global", "currentRecordDigest": stable,
                "targetRecordDigest": desired, "lastSuccessfulLkg": stable, "state": "recovery_required"})}),
            ("configmap", stable_name): cm(stable_name, {
                "record.json": json.dumps({"component": "api", "recordDigest": stable,
                                           "forwardManifestDigest": manifest_digest}),
                "artifact-receipt.json": json.dumps({"component": "api", "configSha": old_rev,
                                                     "immutableRef": image, "topDigest": stable}),
                "release-plan.json": json.dumps({"releases": [{"component": "api", "health": [
                    {"name": "fixture", "type": "pod-http", "expected": "<ok>&"},
                ]}]}),
                "execution-plan.json": json.dumps({"component": "api", "forward": {
                    "configSha": old_rev, "manifestSha": old_rev, "manifestDigest": manifest_digest,
                    "ociRevision": old_rev, "imageRef": image}})}, True),
            ("configmap", candidate_name): cm(candidate_name, {"guardian-record.json": json.dumps({
                "component": "api", "group": "global", "recordDigest": desired,
                "configSha": new_rev, "imageDigest": desired, "lkgRecordDigest": stable})}, True),
            ("replicasets", None): {"items": [{"metadata": meta("api-rs", "rs", "deployment")}]},
            ("pods", None): {"items": [{"metadata": meta("api-pod", "pod", owner),
                "status": {"phase": phase, "containerStatuses": [{"name": "api", "ready": True, "imageID": image}]}}
                for owner, phase in (("rs", "Running"), ("rs", "Failed"), ("unrelated", "Running"))]},
        }
        deployment_version = 0

        def read(resource, name=None, *, selector=None):
            nonlocal deployment_version
            if resource in ("replicasets", "pods"):
                self.assertEqual(selector, "app.kubernetes.io/component=api")
            key = resource, name
            obj = objects[key]
            if move and resource == "deployment":
                deployment_version += 1
                return {**obj, "metadata": {**obj["metadata"], "resourceVersion": str(deployment_version)}}
            return obj

        return read, objects

    def test_reports_exact_identity_drift_and_omits_unowned_or_terminal_pods(self):
        read, _ = self.fixture(drift=True)
        report = snapshot(read)
        self.assertTrue(report["releaseRecordsVerified"])
        self.assertEqual("published_candidate", report["desired"]["source"])
        self.assertEqual("2" * 40, report["deployment"]["template"]["ociRevision"])
        self.assertEqual("1" * 40, report["stable"]["ociRevision"])
        self.assertEqual("1" * 40, report["stable"]["manifestSha"])
        self.assertEqual("sha256:" + "c" * 64, report["stable"]["manifestDigest"])
        self.assertEqual(1, len(report["pods"]))
        self.assertTrue(report["pods"][0]["containers"][0]["ready"])
        self.assertNotIn("private-fixture", json.dumps(report))
        self.assertNotIn("api-pod", json.dumps(report))

    def test_desired_can_point_back_to_canonical_stable_without_candidate_configmap(self):
        read, objects = self.fixture()
        desired_name = "fugue-desired-release-api-global"
        digest = "sha256:533e1e7dfd94152dc493ed8e76540b07dcf5d652c16d9240489e15f19523f5ff"
        objects[("configmap", desired_name)]["data"]["desired.json"] = json.dumps({"recordDigest": digest})
        del objects[("configmap", "fugue-guardian-record-api-global-" + "b" * 16)]
        report = snapshot(read)
        self.assertTrue(report["releaseRecordsVerified"])
        self.assertEqual(digest, report["stable"]["guardianRecordDigest"])
        self.assertEqual(digest, report["desired"]["recordDigest"])
        self.assertEqual("stable_monitor", report["desired"]["source"])
        # Record resolution alone does not declare Guardian healthy.
        self.assertEqual("recovery_required", report["guardian"]["state"])

    def test_rejects_moving_deployment_or_mutable_record(self):
        read, _ = self.fixture(move=True)
        with self.assertRaisesRegex(ValueError, "changed during observation"):
            snapshot(read)
        read, objects = self.fixture()
        objects[("configmap", "fugue-release-record-api-" + "a" * 16)]["immutable"] = False
        with self.assertRaisesRegex(IncompleteIdentity, "not bound") as result:
            snapshot(read)
        self.assertIn("deployment", result.exception.report)
        self.assertNotIn("stable", result.exception.report)

    def test_missing_target_retains_runtime_digest_without_claiming_release(self):
        read, objects = self.fixture()
        del objects[("configmap", "fugue-guardian-record-api-global-" + "b" * 16)]
        container = objects[("pods", None)]["items"][0]["status"]["containerStatuses"][0]
        digest = "containerd://sha256:" + "e" * 64
        container["imageID"] = digest
        with self.assertRaisesRegex(IncompleteIdentity, "fugue-guardian-record-api-global") as result:
            snapshot(read)
        report = result.exception.report
        self.assertEqual(digest, report["pods"][0]["containers"][0]["imageID"])
        self.assertNotIn("guardian", report)
        self.assertNotIn("desired", report)
        self.assertNotIn("private-fixture", json.dumps(report))

    def test_rejects_an_execution_plan_with_a_different_stable_manifest_digest(self):
        read, objects = self.fixture()
        stable = objects[("configmap", "fugue-release-record-api-" + "a" * 16)]
        execution = json.loads(stable["data"]["execution-plan.json"])
        execution["forward"]["manifestDigest"] = "sha256:" + "d" * 64
        stable["data"]["execution-plan.json"] = json.dumps(execution)
        with self.assertRaisesRegex(ValueError, "not bound"):
            snapshot(read)

    def test_retries_a_single_deployment_status_update(self):
        read_fixture, objects = self.fixture()
        deployment_reads = 0

        def read(resource, name=None, *, selector=None):
            nonlocal deployment_reads
            if resource == "deployment":
                deployment_reads += 1
                if deployment_reads == 2:
                    deployment = objects[(resource, name)]
                    objects[(resource, name)] = {
                        **deployment, "metadata": {**deployment["metadata"], "resourceVersion": "2"}
                    }
            return read_fixture(resource, name, selector=selector)

        self.assertTrue(snapshot(read)["releaseRecordsVerified"])
        self.assertEqual(5, deployment_reads)

    def test_retains_an_owned_pod_before_kubernetes_reports_its_status(self):
        read, objects = self.fixture()
        del objects[("pods", None)]["items"][0]["status"]
        report = snapshot(read)
        self.assertEqual(1, len(report["pods"]))
        self.assertEqual([], report["pods"][0]["containers"])

    def test_identifies_runtime_read_failure_without_exposing_its_payload_or_retrying(self):
        read_fixture, _ = self.fixture()
        reads = []

        def read(resource, name=None, *, selector=None):
            reads.append(resource)
            if resource == "replicasets":
                raise ValueError("private-fixture")
            return read_fixture(resource, name, selector=selector)

        with self.assertRaisesRegex(ObservationError, "^replicasets: runtime identity missing or malformed$"):
            snapshot(read)
        self.assertEqual(["deployment", "replicasets"], reads)

    def test_classifies_kubectl_failure_without_exposing_stderr(self):
        result = subprocess.CompletedProcess([], 1, "", "Error from server (Forbidden): private-fixture")
        with patch("subprocess.run", return_value=result):
            with self.assertRaisesRegex(ObservationError, "^read forbidden$"):
                get("pods")

    def test_accepts_status_heartbeat_updates_without_retrying_the_snapshot(self):
        read_fixture, _ = self.fixture()
        status_reads = 0

        def read(resource, name=None, *, selector=None):
            nonlocal status_reads
            obj = read_fixture(resource, name, selector=selector)
            if name != "fugue-release-status-api-global":
                return obj
            status_reads += 1
            payload = json.loads(obj["data"]["status.json"])
            payload.update(observedAt=str(status_reads), statusDigest=str(status_reads),
                           health={"private": str(status_reads)})
            return {**obj, "metadata": {**obj["metadata"], "resourceVersion": str(status_reads)},
                    "data": {"status.json": json.dumps(payload)}}

        report = snapshot(read)
        self.assertTrue(report["releaseRecordsVerified"])
        self.assertEqual(2, status_reads)
        self.assertEqual("recovery_required", report["guardian"]["state"])
        self.assertNotIn("private", json.dumps(report))

    def test_rejects_guardian_replacement_or_release_transition(self):
        for change in ("uid", "state", "targetRecordDigest", "rollbackReceiptDigest"):
            with self.subTest(change=change):
                read_fixture, _ = self.fixture()
                status_reads = 0

                def read(resource, name=None, *, selector=None):
                    nonlocal status_reads
                    obj = read_fixture(resource, name, selector=selector)
                    if name != "fugue-release-status-api-global":
                        return obj
                    status_reads += 1
                    if status_reads % 2:
                        return obj
                    if change == "uid":
                        return {**obj, "metadata": {**obj["metadata"], "uid": "replacement"}}
                    payload = json.loads(obj["data"]["status.json"])
                    payload[change] = "healthy" if change == "state" else "sha256:" + "d" * 64
                    return {**obj, "data": {"status.json": json.dumps(payload)}}

                with self.assertRaisesRegex(ObservationError, "Guardian release identity changed"):
                    snapshot(read)
                self.assertEqual(6, status_reads)
