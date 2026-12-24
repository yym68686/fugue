"""The host and cluster cross the SSH ownership boundary independently of address transfer."""

import json
import os
import unittest
from copy import deepcopy
from unittest.mock import patch

from scripts import edge_host_ssh as ssh
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import digest

TEST_ENVIRONMENT = "unit"


class ClusterSSH(unittest.TestCase):
    def setUp(self):
        self.head = "1" * 40
        self.fence = "f" * 64
        stage = "sha256:" + "2" * 64
        name = "ssh-front-" + digest(canonical({"stage": stage, "node": "old"}))[:24]
        self.row = {
            "machine": "machine",
            "node": "old",
            "nodeUID": "node-id",
            "bootID": "old-boot",
            "state": "held",
            "roles": {"edge": True, "dns": False},
        }
        labels = {
            ssh.SLOT: name,
            ssh.OWNER: ssh.MANAGER,
            ssh.COMPONENT: "fugue-ssh-front",
            "fugue.pro/ssh-front-node": "old",
        }
        self.d = {
            "kind": "Deployment",
            "metadata": {
                "namespace": "ns",
                "name": name,
                "uid": "00000000-0000-0000-0000-000000000001",
                "generation": 3,
                "resourceVersion": "11",
                "labels": labels,
                "annotations": {ssh.STAGE: stage},
            },
            "spec": {
                "template": {
                    "metadata": {"labels": dict(labels)},
                    "spec": {"nodeName": "old", "containers": [{"name": "ssh-front", "image": "selected"}]},
                },
                "replicas": 1,
                "selector": {"matchLabels": {ssh.SLOT: name}},
            },
        }
        self.pin = {"name": name, "uid": self.d["metadata"]["uid"], "spec": digest(canonical(self.d["spec"]))}
        self.config = {
            "schema": "fugue.edge-cluster-ssh/v1",
            "generation": 1,
            "action": "suspend",
            "hostRevision": self.head,
            "deployments": [self.pin],
        }
        self.services = [
            {"metadata": {"uid": "retained", "namespace": "ns"}, "spec": {"selector": {ssh.SLOT: name}}}
        ]
        self.objects = {"deployments": [self.d], "horizontalpodautoscalers": []}
        self.writes = []
        self.intent = {
            "machine": "machine",
            "nodeUID": "node-id",
            "action": "resume-host",
            "detachment": "2" * 40,
            "revision": "4" * 40,
            "fence": self.fence,
        }
        self.anchor = {
            "machine": "machine",
            "action": "detach",
            "head": "2" * 40,
            "boot": "old-boot",
            "inspection": {"result": {"ssh": {"copies": 1}}},
            "exit": {"ssh": "routes"},
            "coverage": {"address": "other"},
            "fence": {"head": "2" * 40, "result": {"report": "proof", "fence": self.fence}},
        }
        self.selected = {
            "state": "committed",
            "digest": "a" * 64,
            "live": {"boot": "new-boot", "machine": "machine", "role": "edge", "current": {"revision": "4" * 40}},
        }
        self.proof = {
            "head": self.head,
            "action": "inspect-fence",
            "result": {
                "observed": self.selected,
                "state": "isolated",
                "previous_boot": "old-boot",
                "report": "proof",
                "head": "2" * 40,
                "fence": self.fence,
            },
        }
        self.report = {
            "head": self.head,
            "action": "resume-host",
            "detachment": "2" * 40,
            "fence": self.fence,
            "boot": "new-boot",
            "machine": "machine",
            "receipts": [self.proof],
            "selected": self.selected,
            "coverage": {"address": "other", "ssh": {"digest": "routes"}},
            "admission": {"body": "ok"},
        }

    def inventory(self):
        return ssh.inventory(
            self.config,
            self.row,
            "ns",
            self.fence,
            self.services,
            "retained",
            lambda resource, *args: self.objects[resource],
        )

    def test_only_the_authorized_template_can_be_paused(self):
        for field, value in (("uid", "other"), ("ownerReferences", [{}]), ("deletionTimestamp", "now")):
            with (
                self.subTest(field=field),
                patch.dict(self.d["metadata"], {field: value}),
                self.assertRaises(ValueError),
            ):
                self.inventory()
        for field, value in (("replicas", 0), ("replicas", 2), ("paused", True), ("revisionHistoryLimit", 8)):
            with (
                self.subTest(field=field),
                patch.dict(self.d["spec"], {field: value}),
                self.assertRaises(ValueError),
            ):
                self.inventory()
        with (
            patch.dict(self.d["metadata"]["annotations"], {ssh.STAGE: "sha256:" + "d" * 64}),
            self.assertRaises(ValueError),
        ):
            self.inventory()
        with patch.dict(self.d["spec"]["template"]["spec"], {"nodeName": "other"}), self.assertRaises(ValueError):
            self.inventory()
        self.services[0]["metadata"]["uid"] = "foreign"
        with self.assertRaisesRegex(ValueError, "selector"):
            self.inventory()
        self.objects["horizontalpodautoscalers"] = [
            {"spec": {"scaleTargetRef": {"kind": "Deployment", "name": self.pin["name"]}}}
        ]
        with self.assertRaisesRegex(ValueError, "autoscaler"):
            self.inventory()

    def test_replacement_requires_the_acknowledged_and_selected_ready_peer(self):
        service = {
            "metadata": {"uid": "service", "namespace": "ns", "name": "public", "labels": {ssh.OWNER: ssh.bindings.SSH}},
            "spec": {
                "type": "ClusterIP", "ipFamilies": ["IPv4"], "externalTrafficPolicy": "Local",
                "externalIPs": ["other"], "selector": {ssh.SLOT: "next"},
                "ports": [{"port": 24567, "protocol": "TCP"}],
            },
        }
        peer = {"node": "next", "sshFronts": [{"uid": "peer", "ready": True, "hostNetwork": False}]}
        coverage = {"address": "other", "ssh": {"receipts": [{"uid": "peer"}]}}
        ref = {"uid": "peer", "namespace": "ns", "name": "listener"}
        pod = {"metadata": ref, "spec": {"nodeName": "next"}, "status": {"podIP": "192.0.2.3"}}
        endpoint = {
            "addresses": ["192.0.2.3"], "nodeName": "next", "conditions": {"ready": True},
            "targetRef": dict(ref, kind="Pod"),
        }
        selected = {
            "metadata": {"ownerReferences": [{"kind": "Service", "uid": "service", "controller": True}]},
            "ports": [{"name": "ssh-24567", "protocol": "TCP", "port": 24567}],
            "endpoints": [endpoint],
        }

        def query(resource, *args):
            if resource == "pods":
                self.assertEqual(args, ("-n", "ns", "-l", ssh.SLOT + "=next"))
                return [pod]
            self.assertEqual(resource, "endpointslices")
            self.assertEqual(args, ("-n", "ns", "-l", "kubernetes.io/service-name=public"))
            return [selected]

        ssh.check_replacement([service], peer, coverage, "ns", query)
        for item, delta in (
            (service["spec"], {"externalIPs": ["elsewhere"]}),
            (coverage["ssh"], {"receipts": [{"uid": "old"}]}),
            (peer["sshFronts"][0], {"ready": False}),
            (endpoint["conditions"], {"terminating": True}),
            (endpoint["targetRef"], {"uid": "stale"}),
        ):
            with self.subTest(delta=delta), patch.dict(item, delta), self.assertRaises(ValueError):
                ssh.check_replacement([service], peer, coverage, "ns", query)

    def test_unreachable_node_or_admitted_host_alone_is_insufficient(self):
        ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        for field, value in (("state", "candidate"), ("nodeUID", "other"), ("bootID", "unknown")):
            with patch.dict(self.row, {field: value}), self.assertRaises(ValueError):
                ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        for field, value in (
            ("admission", None),
            ("receipts", []),
            ("head", "wrong"),
            ("boot", "old-boot"),
            ("fence", "0" * 64),
            ("selected", dict(self.selected, digest="b" * 64)),
        ):
            with (
                self.subTest(field=field),
                patch.dict(self.report, {field: value}),
                self.assertRaises(ValueError),
            ):
                ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        self.report["coverage"]["ssh"]["digest"] = "different"
        with self.assertRaisesRegex(ValueError, "replacement"):
            ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)

    def test_restore_requires_signed_return_and_new_cluster_boot(self):
        self.config["action"] = "restore"
        with self.assertRaisesRegex(ValueError, "return"):
            ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        self.intent["action"] = "return-cluster"
        self.report.update(action="return-cluster", task="restored")
        with self.assertRaisesRegex(ValueError, "return"):
            ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        self.row.update(state="candidate", bootID="third-boot", clusterRoles=[], dependencies=[])
        ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        self.row.update(state="blocked", dependencies=["ssh_handoff"])
        ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)
        self.row["dependencies"].append("other_namespace")
        with self.assertRaisesRegex(ValueError, "return"):
            ssh.authorized(self.config, self.intent, self.report, self.anchor, self.row)

    def kube(self, *args):
        self.assertEqual(args[:3], ("patch", "deployment", self.pin["name"]))
        patch_data = json.loads(args[args.index("-p") + 1])
        self.assertEqual(set(patch_data), {"metadata", "spec"})
        self.assertEqual(set(patch_data["spec"]), {"replicas"})
        result = deepcopy(self.d)
        m = result["metadata"]
        for k in ("uid", "resourceVersion"):
            self.assertEqual(m[k], patch_data["metadata"][k])
        mark = patch_data["metadata"]["annotations"][ssh.MARK]
        if mark is None:
            del m["annotations"][ssh.MARK]
        else:
            m["annotations"][ssh.MARK] = mark
        result["spec"].update(patch_data["spec"])
        m["generation"] += 1
        m["resourceVersion"] = str(int(m["resourceVersion"]) + 1)
        if "--dry-run=server" not in args:
            self.d.update(result)
            self.writes.append(result["spec"]["replicas"])
        return result

    def test_suspend_and_restore_preserve_address_and_template(self):
        original = deepcopy(self.d["spec"])
        with patch.object(ssh, "kubectl", self.kube):
            (target,) = self.inventory()
            ssh.change("ns", target, 0, preview=True)
            self.assertEqual(self.d["spec"], original)
            ssh.change("ns", target, 0, preview=False)
            (retained,) = self.inventory()
            self.assertEqual(retained["replicas"], 0)
            with patch.object(self, "fence", "0" * 64), self.assertRaises(ValueError):
                self.inventory()
            ssh.change("ns", retained, 1, preview=False)
        self.assertEqual(self.writes, [0, 1])
        self.assertEqual(self.d["spec"], original)
        self.assertNotIn(ssh.MARK, self.d["metadata"]["annotations"])

    def test_bad_declaration_or_duplicate_target_has_no_authority(self):
        old = dict(self.config, generation=0)
        ssh.transition(old, self.config)
        for field, value in (
            ("generation", 3),
            ("action", "other"),
            ("hostRevision", ""),
            ("deployments", []),
            ("deployments", [self.pin, self.pin]),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                ssh.transition(old, dict(self.config, **{field: value}))

    def test_plan_only_dry_runs_a_separate_current_assignment(self):
        old = dict(self.config, generation=0, action="disabled", deployments=[], hostRevision="")
        with (
            patch.dict(os.environ, FUGUE_FLEET_ATTEMPT="1"),
            patch.object(ssh, "read", return_value=self.config),
            patch.object(ssh, "observe", side_effect=lambda *args: self.inventory()) as observe,
            patch.object(ssh, "kubectl", side_effect=self.kube) as kube,
            patch.object(ssh, "invoke") as git,
        ):
            git.side_effect = [canonical(self.config)]
            self.assertIsNone(ssh.plan("0" * 40, self.head, "ns", None))
            observe.assert_not_called()
            git.side_effect = [canonical(old), self.head.encode(), b"another-change"]
            with self.assertRaisesRegex(ValueError, "separate"):
                ssh.plan("0" * 40, self.head, "ns", None)
            kube.assert_not_called()
            git.side_effect = [canonical(old), self.head.encode(), str(ssh.CONFIG).encode()]
            plan = ssh.plan("0" * 40, self.head, "ns", None)
            self.assertEqual(plan["slots"], self.inventory())
            self.assertEqual(self.writes, [])
            self.assertIn("--dry-run=server", kube.call_args.args)

    @patch.dict(os.environ, FUGUE_FLEET_EVENT="push", FUGUE_FLEET_ATTEMPT="1")
    def test_reobservation_and_current_head_precede_every_write(self):
        result = []
        prepared = {"head": self.head, "config": self.config, "slots": self.inventory()}
        with (
            patch.object(ssh, "kubectl", self.kube),
            patch.object(ssh, "read", return_value=self.config),
            patch.object(ssh, "observe", side_effect=lambda *args: self.inventory()),
            patch.object(ssh, "invoke", return_value=b"other refs/heads/main") as git,
        ):
            with self.assertRaisesRegex(ValueError, "superseded"):
                ssh.apply(prepared, self.head, "ns", None, result.append)
            git.return_value = (self.head + " refs/heads/main").encode()
            self.d["metadata"]["generation"] += 1
            with self.assertRaisesRegex(ValueError, "predecessor"):
                ssh.apply(prepared, self.head, "ns", None, result.append)
            self.assertEqual(self.writes, [])
            prepared["slots"] = self.inventory()
            ssh.apply(prepared, self.head, "ns", None, result.append)
            self.assertEqual(self.writes, [0])
            self.assertEqual(result[-1]["observed"][0]["replicas"], 0)
            prepared["slots"] = self.inventory()
            ssh.apply(prepared, self.head, "ns", None, result.append)
            self.assertEqual(self.writes, [0])
