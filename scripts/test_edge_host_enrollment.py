"""Exercise the authenticated enrollment boundary without touching a node."""
import base64
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from scripts import edge_host_enrollment as enrollment


class HostEnrollment(unittest.TestCase):
    def setUp(self):
        self.head = "a"*40
        self.row = dict(machine="machine-a", node="node-a", nodeUID="uid-a", bootID="boot-a",
                        clusterRoles=[], state="blocked", dependencies=["ssh_handoff"], roles={"edge": True})
        self.snapshot = dict(schema="fugue.edge-host-inventory/v1", revision=self.head, nodes=[self.row])
        self.policy = dict(schema="fugue.edge-host-enrollment/v1", revision="c"*40, action="inspect",
                           run=1, attempt=1, generation=2, nodeUID="uid-a", machine="machine-a",
                           bootHash=enrollment.digest(b"boot-a"), manifest="d"*64, archive="e"*64)

    def test_registration_checks_inventory_before_bootstrap(self):
        self.assertEqual(enrollment.target(self.policy, self.snapshot, self.head), self.row)
        for changed in ({"bootID": "new"}, {"state": "mixed"}, {"clusterRoles": ["volume"]},
                        {"dependencies": ["other_namespace"]}, {"nodeUID": "other"}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                enrollment.target(self.policy, {**self.snapshot, "nodes": [{**self.row, **changed}]}, self.head)

    def test_ephemeral_signing_key_and_exact_task_status(self):
        private = enrollment.invoke("openssl", "genpkey", "-algorithm", "ed25519")
        public = enrollment.invoke("openssl", "pkey", "-pubout", data=private)
        manifest = {"arch":"amd64", "files":{"bin/fugue-edge-host":"f"*64}}
        payload, fields = enrollment.issue(self.policy, self.row, manifest, "updater-a",
                                           self.head, "example/platform", private)
        data = base64.b64decode(payload["statement"])
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            (directory/"message").write_bytes(data)
            (directory/"sig").write_bytes(bytes.fromhex(payload["signature"]))
            subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", "/dev/stdin",
                            "-rawin", "-in", "message", "-sigfile", "sig"], cwd=root, input=public,
                           stdout=subprocess.DEVNULL, check=True)
        self.assertEqual(fields, json.loads(data))
        self.assertEqual(fields["boot"], self.row["bootID"])
        self.assertEqual(fields["machine"], self.row["machine"])
        self.assertEqual(fields["expires"]-fields["issued"], 900)
        task = {"type":enrollment.TASK, "id":"t", "status":"completed", "node_updater_id":fields["updater"],
                "machine_id":fields["machine"], "cluster_node_name":fields["node"]}
        receipt = {k:fields[k] for k in ("machine", "head", "boot", "manifest", "manager")}
        receipt.update(state="verified", statement=enrollment.digest(data))
        task["result_message"] = json.dumps(receipt)
        api = mock.Mock(return_value={"task":task})
        self.assertEqual(enrollment.deliver(api, payload, fields), {**receipt,"task":"t"})
        api.assert_called_once_with("POST","/v1/node-update-tasks",
                                    dict(node_updater_id="updater-a",type=enrollment.TASK,payload=payload))
        observed = mock.Mock(return_value={"tasks":[{**task,"payload":payload}]})
        prior = {**receipt, "task":"t"}
        enrollment.verify_inspection(observed, prior, fields)
        for change in ({"boot":"new"}, {"archive":"0"*64}, {"updater":"replaced"}, {"head":"c"*40}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                enrollment.verify_inspection(observed, prior, {**fields, **change})
        with self.assertRaises(ValueError):
            enrollment.verify_inspection(observed, {**prior,"state":"enrolled"}, fields)
        task["result_message"] = json.dumps({**receipt,"manager":"b"*64})
        with self.assertRaisesRegex(ValueError,"receipt mismatch"):
            enrollment.deliver(api,payload,fields)

    def test_preparation_requires_existing_role_budget_and_exact_manager(self):
        d = {**self.policy, "action":"check-role", "role":"edge", "budget":512<<20, "predecessor":"a"*64}
        row = enrollment.target(d,self.snapshot,self.head)
        manifest = {"arch":"amd64", "files":{"bin/fugue-edge-host":"f"*64}}
        fields = enrollment.command(d,row,manifest,"updater-a",self.head,"example/platform")
        for key in ("budget","predecessor","role"):
            self.assertEqual(fields[key],d[key])
        self.assertEqual(enrollment.capability(d["action"]),enrollment.PREPARE)
        for changes in ({"role":"dns"},{"budget":0},{"budget":True},{"action":"enroll"},{"predecessor":"absent"}):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                enrollment.target({**d,**changes},self.snapshot,self.head)

    def test_only_the_current_push_can_publish(self):
        with mock.patch.object(enrollment,"gh") as gh, mock.patch.object(enrollment,"invoke") as invoke:
            gh.side_effect = [[], {"object":{"sha":self.head}}]
            with self.assertRaisesRegex(ValueError,"superseded"):
                enrollment.distribute(self.policy, Path("unused"), "example/platform", publish=True)
            invoke.assert_not_called()

    def test_offline_qualification_cross_checks_both_files(self):
        with tempfile.TemporaryDirectory() as root:
            work = Path(root)
            data = {"revision":self.head,"arch":"amd64","schema":"fugue.edge-host-package/v1"}
            archive = work/"edge-host-linux-amd64.tar.gz"
            archive.write_bytes(b"qualified")
            (work/"manifest.json").write_text(json.dumps(data))
            (work/"revision").write_text(self.head)
            m = enrollment.digest((work/"manifest.json").read_bytes())
            sha = enrollment.digest(archive.read_bytes())
            (work/"verified-manifest.sha256").write_text(m)
            (work/"package.sha256").write_text(f"{m}  manifest.json\n{sha}  {archive.name}\n")
            self.assertEqual(enrollment.package(work,self.head),(data,archive,{"manifest":m,"archive":sha}))
            with self.assertRaisesRegex(ValueError,"manifest mismatch"):
                enrollment.package(work,"e"*40)
            archive.write_bytes(b"modified")
            with self.assertRaisesRegex(ValueError,"checksum"):
                enrollment.package(work,self.head)

    def test_publication_never_overwrites_a_tag_or_changes_cli_latest(self):
        with tempfile.TemporaryDirectory() as root, mock.patch.object(enrollment,"gh") as gh, \
                mock.patch.object(enrollment,"invoke") as invoke:
            archive = Path(root)/"edge-host-linux-amd64.tar.gz"
            archive.write_bytes(b"build")
            release = {"draft":False, "prerelease":True, "assets":[{"name":archive.name, "size":5,
                       "digest":"sha256:"+self.policy["archive"]}]}
            (archive.parent/"manifest.json").write_bytes(b"version")
            release["assets"].append(dict(name="manifest.json", size=7, digest="sha256:"+self.policy["manifest"]))
            gh.side_effect = [release,{"object":{"type":"commit","sha":self.policy["revision"]}}]
            enrollment.distribute(self.policy,archive,"example/platform")
            invoke.assert_not_called()
            self.assertEqual(len(gh.call_args_list),2)
            gh.side_effect = [release,{"object":{"type":"commit","sha":"d"*40}}]
            with self.assertRaises(ValueError):
                enrollment.distribute(self.policy,archive,"example/platform")
            invoke.assert_not_called()
