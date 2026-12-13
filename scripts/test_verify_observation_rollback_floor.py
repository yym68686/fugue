import copy
import json
import unittest
from unittest.mock import Mock

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback, digest, verified_artifact


class ObservationRollbackFloorTest(unittest.TestCase):
    def fixture(self, component="api"):
        workload = {"deployment": "example-api", "container": "api", "revision": "b" * 40, "image": "registry.example/platform/api@sha256:" + "b" * 64}
        state_name = f"fugue-release-monitor-{component}"
        record_name = f"fugue-release-record-{component}-" + "c" * 16
        rollback_revision = "a" * 40
        rollback_image = "registry.example/platform/api@sha256:" + "a" * 64
        plan = {"component": component, "configSha": workload["revision"], "planDigest": "sha256:" + "e" * 64}
        terminal = {"component": component, "status": "verified", "executionPlanDigest": plan["planDigest"], "receiptDigest": "sha256:" + "f" * 64}
        record = {"recordDigest": "sha256:" + "c" * 64, "component": component, "configSha": workload["revision"], "executionPlanDigest": plan["planDigest"], "terminalReceiptDigest": terminal["receiptDigest"]}
        data = {"terminal-result.json": json.dumps(terminal)}
        for field, revision, image in (("forward", workload["revision"], workload["image"]), ("lkg", rollback_revision, rollback_image),):
            payload = {"kind": "Deployment", "metadata": {"name": workload["deployment"]}, "spec": {"template": {"metadata": {"annotations": {"fugue.pro/oci-revision": revision}}, "spec": {"containers": [{"name": "api", "image": image}]}}}}
            manifest = json.dumps({"items": [payload]}, separators=(",", ":"))
            key = "forwardManifestDigest" if field == "forward" else "lkgManifestDigest"
            record[key] = digest(manifest)
            plan[field] = {"present": True, "imageRef": image, "ociRevision": revision, "manifestDigest": record[key]}
            data[field + ".json"] = manifest
        data["record.json"] = json.dumps(record)
        data["execution-plan.json"] = json.dumps(plan)
        pointer = {"metadata": {"resourceVersion": "17"}, "data": {"recordName": record_name, "state.json": json.dumps({"component": component, "configSha": workload["revision"], "consecutiveFailures": 0, "recordDigest": record["recordDigest"]})}}
        immutable = {"immutable": True, "metadata": {"labels": {"fugue.pro/component": component}}, "data": data}
        objects = {state_name: pointer, record_name: immutable}
        provision = Mock()
        provision.get.side_effect = lambda kind, name: objects[name]
        return provision, component, workload, objects, (rollback_revision, rollback_image)

    def test_artifact_requires_current_immutable_terminal_and_exact_forward_target(self):
        provision, component, workload, objects, _ = self.fixture("observation-worker")
        data = next(o["data"] for o in objects.values() if o.get("immutable"))
        revision, image = workload["revision"], workload["image"]
        artifact, release = "sha256:" + "1" * 64, "sha256:" + "2" * 64
        for key in ("record.json", "execution-plan.json"):
            row = json.loads(data[key])
            row.update(artifactDigest=artifact, releasePlanDigest=release)
            if "forward" in row:
                row["forward"]["configSha"] = revision
            data[key] = json.dumps(row)
        receipt = dict(kind="ImmutableComponentArtifactReceipt", apiVersion="release.fugue.dev/v2",
                       configSha=revision, sourceSha=revision, ociRevision=revision, component=component,
                       immutableRef=image, receiptDigest=artifact, planDigest=release)
        data["artifact-receipt.json"] = json.dumps(receipt)
        self.assertEqual(verified_artifact(provision, component, revision, image), receipt)
        for key, field in (("terminal-result.json", "status"), ("record.json", "artifactDigest"),
                           ("execution-plan.json", "releasePlanDigest"), ("artifact-receipt.json", "receiptDigest"),
                           ("artifact-receipt.json", "sourceSha"), ("artifact-receipt.json", "immutableRef"),
                           ("forward.json", "items")):
            saved = data[key]
            data[key] = json.dumps({**json.loads(saved), field: "changed"})
            with self.subTest(key=key, field=field), self.assertRaises(ProvisionError):
                verified_artifact(provision, component, revision, image)
            data[key] = saved

    def test_returns_exact_lkg_for_the_current_workload(self):
        provision, component, workload, _, expected = self.fixture()
        self.assertEqual(checked_rollback(provision, component, workload), expected)

    def test_binding_rollout_checks_forward_and_rollback_templates_separately(self):
        provision, component, workload, _, expected = self.fixture("observation-identity")
        forward, rollback = Mock(), Mock()
        self.assertEqual(checked_rollback(provision, component, workload, verify_template=forward, verify_lkg_template=rollback), expected)
        self.assertEqual(forward.call_count, 1)
        self.assertEqual(rollback.call_count, 1)
        self.assertEqual(forward.call_args.args[1], workload)
        self.assertEqual(rollback.call_args.args[1], {**workload, "revision": expected[0], "image": expected[1]})
        rollback.side_effect = ProvisionError("unapproved rollback template")
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, workload, verify_template=forward, verify_lkg_template=rollback)

    def test_initial_storage_audit_rollback_is_proven_absent(self):
        provision, component, workload, objects, _ = self.fixture("storage-audit-worker")
        data = next(value["data"] for value in objects.values() if value.get("immutable"))
        plan = json.loads(data["execution-plan.json"])
        record = json.loads(data["record.json"])
        data["lkg.json"] = json.dumps({"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": None})
        record["lkgManifestDigest"] = digest(data["lkg.json"])
        plan["lkg"] = {"configSha": "", "manifestSha": "", "imageRef": "", "ociRevision": "", "present": False, "manifestDigest": record["lkgManifestDigest"]}
        data["execution-plan.json"] = json.dumps(plan)
        data["record.json"] = json.dumps(record)
        self.assertIsNone(checked_rollback(provision, component, workload, allow_absent=True))
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, workload)
        plan["lkg"]["imageRef"] = workload["image"]
        data["execution-plan.json"] = json.dumps(plan)
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, workload, allow_absent=True)

    def test_refuses_different_live_source_and_mutable_or_tampered_record(self):
        provision, component, workload, objects, _ = self.fixture()
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, {**workload, "revision": "d" * 40})
        record = next(v for v in objects.values() if "immutable" in v)
        record["immutable"] = False
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, workload)
        record["immutable"] = True
        record["data"]["lkg.json"] += " "
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, workload)

    def test_refuses_pointer_that_moved_during_admission(self):
        provision, component, workload, objects, _ = self.fixture()
        pointer, record = list(objects.values())
        changed = copy.deepcopy(pointer)
        changed["metadata"]["resourceVersion"] = "18"
        provision.get.side_effect = [pointer, record, changed]
        with self.assertRaises(ProvisionError):
            checked_rollback(provision, component, workload)


if __name__ == "__main__":
    unittest.main()
