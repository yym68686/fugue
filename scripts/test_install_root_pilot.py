import hashlib
import json
import shutil
import subprocess
import unittest
from unittest.mock import patch

from scripts import install_root_pilot as pilot
from scripts import release_operations as operations


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


class RootStoragePilotTests(unittest.TestCase):
    def setUp(self):
        self.node = "worker-a"
        self.config = dict(version=1, node=self.node, nodeUID="11111111-2222-3333-4444-555555555555",
                           systemUUIDSHA256=digest("synthetic"), manifestSHA256="0" * 64)

    def test_only_the_explicit_declaration_selects_a_writer(self):
        changes = {k: "M" for k in ("scripts/install_root_pilot.py", ".github/workflows/ci.yml",
                                    "deploy/helm/fugue/templates/root-localpv.yaml")}

        def plan():
            return operations.plan("a" * 40, "b" * 40, changes)["operations"]

        self.assertEqual(plan(), [])
        changes[str(pilot.CONFIG)] = "A"
        self.assertEqual(plan(), ["root_storage_pilot"])

    def test_scoped_consumer_patch_requires_exact_unchanged_predecessor(self):
        key = ("ValidatingAdmissionPolicy", pilot.POLICIES[1])
        original = dict(kind=key[0], metadata=dict(name=key[1], uid=self.config["nodeUID"],
                        resourceVersion="7", generation=2), status=dict(observedGeneration=2),
                        spec=dict(failurePolicy="Fail", validations=[dict(expression=e)
                                  for e in ("ns", "account", "old", "devices")]))
        old = json.dumps(original)
        desired = json.loads(old)
        desired["spec"]["validations"][2]["expression"] = "new"
        updated = json.dumps(desired)
        config = dict(self.config, version=2, consumerUID=self.config["nodeUID"],
                      previousConsumerSpecSHA256=pilot.spec_hash(original["spec"]))
        pilot.validate(config)
        sc = dict(kind="StorageClass", metadata=dict(name=pilot.CLASS, annotations={}),
                  provisioner="openebs.io/local", reclaimPolicy="Retain",
                  volumeBindingMode="WaitForFirstConsumer")
        binding = dict(metadata={}, spec=dict(policyName=key[1], validationActions=["Deny"]))

        def run(case, apply=True):
            with patch.object(pilot, "check_node"), patch.object(pilot, "get",
                 side_effect=[{}, sc, binding, json.loads(old), json.loads(updated)]), \
                 patch.object(pilot, "kube", side_effect=[updated, updated, updated]) as kube:
                pilot.update_consumer(case, "rendered", apply)
                return kube.call_args_list

        for wrong in (dict(consumerUID="replaced"), dict(previousConsumerSpecSHA256=digest("drift"))):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                run({**config, **wrong})
        self.assertEqual(len(run(config, False)), 2)
        calls = run(config)
        self.assertEqual(len(calls), 3)
        for call, option in zip(calls[1:], ("--dry-run=server", "--dry-run=none")):
            self.assertEqual(call.args[:3], ("patch", *key))
            self.assertIn(option, call.args)
            self.assertEqual(json.loads(call.args[call.args.index("-p") + 1]), [
                dict(op="test", path="/metadata/uid", value=config["consumerUID"]),
                dict(op="test", path="/metadata/resourceVersion", value="7"),
                dict(op="replace", path="/spec/validations/2/expression", value="new")])

    def test_validation_rejects_ambiguous_target_or_revision(self):
        pilot.validate(self.config)
        for other in ({"version": True}, {"node": "worker-a,worker-b"}, {"nodeUID": "latest"},
                      {"systemUUIDSHA256": ""}, {"manifestSHA256": "*"}, {"unreviewed": True}):
            with self.subTest(fields=other), self.assertRaises(ValueError):
                pilot.validate({**self.config, **other})

    def test_unhealthy_or_replaced_node_stops_before_any_creation(self):
        info = dict(operatingSystem="linux", architecture="amd64", systemUUID="SYNTHETIC")
        node = dict(metadata=dict(uid=self.config["nodeUID"], name=self.node,
                                  labels={"kubernetes.io/hostname": self.node}), spec={},
                    status=dict(nodeInfo=info, conditions=[dict(type="Ready", status="True"),
                                                         dict(type="DiskPressure", status="False")]))
        pilot.check_node(self.config, node)
        for change in [dict(nodeUID="replacement"), dict(systemUUIDSHA256=digest("other")), dict(node="worker-b")]:
            with self.assertRaises(ValueError):
                pilot.check_node({**self.config, **change}, node)
        node["spec"]["unschedulable"] = True
        with self.assertRaises(ValueError):
            pilot.check_node(self.config, node)
        node["spec"].clear()
        node["status"]["conditions"][1]["status"] = "True"
        with self.assertRaises(ValueError):
            pilot.check_node(self.config, node)

    def test_pod_must_be_stable_and_running_the_reviewed_image(self):
        image = "example.invalid/driver@sha256:" + "b" * 64
        spec = dict(nodeName=self.node, serviceAccountName=pilot.DRIVER,
                    containers=[dict(args=["--node-deployment", "--logtostderr=true"], image=image)])
        desired = dict(spec=dict(template=dict(spec=spec)))
        status = dict(ready=True, restartCount=0, imageID=image, state={"running": {}})
        pod = dict(metadata={}, spec=spec, status=dict(containerStatuses=[status]))
        pilot.check_driver(self.config, desired, [pod])
        for changes in (dict(restartCount=1), dict(ready=False), dict(imageID=image + "0"), dict(state={"waiting": {}})):
            wrong = {**pod, "status": dict(containerStatuses=[{**status, **changes}])}
            with self.subTest(change=changes), self.assertRaises(ValueError):
                pilot.check_driver(self.config, desired, [wrong])
        with self.assertRaises(ValueError):
            pilot.check_driver(self.config, desired, [pod, pod])

    def test_manifest_must_be_complete_even_if_its_hash_was_approved(self):
        manifest = "kind: Deployment\nmetadata:\n  name: " + pilot.DRIVER + "\n"
        with self.assertRaisesRegex(ValueError, "incomplete"):
            pilot.documents({**self.config, "manifestSHA256": digest(manifest)}, manifest)
        with self.assertRaisesRegex(ValueError, "differs"):
            pilot.documents(self.config, manifest)

    @unittest.skipUnless(shutil.which("helm"), "chart rendering requires Helm")
    def test_installation_is_create_only_and_the_class_is_last(self):
        rendered = pilot.render(self.node)
        self.config["manifestSHA256"] = digest(rendered)
        docs = pilot.documents(self.config, rendered)
        self.assertEqual(pilot.ORDER[-1], ("StorageClass", pilot.CLASS))
        for policy in pilot.POLICIES:
            self.assertLess(pilot.ORDER.index(("ValidatingAdmissionPolicyBinding", policy)),
                            pilot.ORDER.index(("ClusterRoleBinding", pilot.DRIVER)))
        role = docs[("ClusterRole", pilot.DRIVER)]
        self.assertNotIn('"pods"', role)
        self.assertNotIn('"delete"', role)
        self.assertIn('resourceNames: ["worker-a"]', role)
        self.assertIn("object.spec.claimRef.uid", docs[("ValidatingAdmissionPolicy", pilot.DRIVER)])
        dep = docs[("Deployment", pilot.DRIVER)]
        for value in ("type: Directory\n", "readOnlyRootFilesystem: true", "minReadySeconds: 20",
                      "allowPrivilegeEscalation: false", 'drop: ["ALL"]', "image: docker.io/openebs/provisioner-localpv@sha256:"):
            self.assertIn(value, dep)
        with patch.object(pilot, "check_cluster"), patch.object(pilot, "get", return_value={}), \
                patch.object(pilot, "kube") as create, self.assertRaisesRegex(ValueError, "existing resource"):
            pilot.install(self.config, rendered, True)
        create.assert_not_called()

    @unittest.skipUnless(shutil.which("helm"), "chart rendering requires Helm")
    def test_shared_provisioner_and_local_mode_exclude_each_other(self):
        cases = [("", "one approved node is required"),
                 (",nodeStorage.rootPilotNodeName=worker-a,openebs.localpv-provisioner.enabled=true", "no shared Hostpath")]
        for options, message in cases:
            attempt = subprocess.run(["helm", "template", "fugue", "deploy/helm/fugue", "--set",
                                      "nodeStorage.enabled=true,nodeStorage.rootPilotProvisioner=true" + options],
                                     capture_output=True, text=True)
            self.assertNotEqual(attempt.returncode, 0)
            self.assertIn(message, attempt.stderr)


if __name__ == "__main__":
    unittest.main()
