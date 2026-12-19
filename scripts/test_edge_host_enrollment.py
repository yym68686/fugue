"""Exercise the authenticated enrollment boundary without touching a node."""
import base64
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from scripts import edge_host_enrollment as enrollment

TEST_ENVIRONMENT = "unit"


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

    def test_manager_replacement_carries_an_exact_predecessor(self):
        d = dict(self.policy,predecessor="b"*64)
        row = enrollment.target(d,self.snapshot,self.head)
        manifest = {"arch":"amd64", "files":{"bin/fugue-edge-host":"f"*64}}
        command = enrollment.command(d,row,manifest,"updater-a",self.head,"example/platform")
        self.assertEqual(command["predecessor"], d["predecessor"])
        with self.assertRaises(ValueError):
            enrollment.target(dict(d,predecessor="any"),self.snapshot,self.head)
        with self.assertRaises(ValueError):
            enrollment.command(dict(d,predecessor="f"*64),row,manifest,"updater-a",self.head,"example/platform")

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


class TestGatewayEnrollment(unittest.TestCase):
    def setUp(self):
        from scripts import edge_gateway_pair as service
        self.service = service
        self.rev = "a"*40
        self.src = dict(machine="machine-a",node="node-1",group="group-1",nodeUID="node-uid",bootID="base",roles={"edge":True},
                        state="blocked",runtime="cluster",dependencies=["ssh_handoff"],clusterRoles=[])
        self.dst = {**self.src,"node":"node-2","nodeUID":"uid-2","machine":"machine-b","state":"mixed","clusterRoles":["volume"]}
        self.facts = dict(revision=self.rev,schema="fugue.edge-host-inventory/v1",nodes=[self.src,self.dst])
        ids = {s:dict(machine=m["machine"],nodeUID=m["nodeUID"],bootHash=enrollment.digest(m["bootID"].encode()))
               for s,m in (("sender",self.src),("receiver",self.dst))}
        pair = dict(sender="node-1",receiver="node-2",sender_ip="100.64.0.1",receiver_ip="100.64.0.2",
                    generation=1,port=19907,group="group-1")
        self.before = dict(schema="fugue.edge-host-pairing/v1",generation=0,action="disabled")
        self.current = dict(schema=self.before["schema"],generation=1,action="create-identity",members=ids,pair=pair)

    def test_exclusive_action_and_both_live_members(self):
        with self.assertRaises(ValueError):
            enrollment.selected([str(enrollment.CONFIG),str(enrollment.PAIRING)])
        check = self.service.pairing
        self.assertEqual(check(self.current,self.before,self.facts,self.rev),{"sender":self.src,"receiver":self.dst})
        bind = {**self.current,"generation":2,"action":"bind-peer"}
        check(bind,self.current,self.facts,self.rev)
        for change in (dict(group="other"),dict(port=443),dict(receiver_ip="203.0.113.7"),dict(generation=2)):
            with self.subTest(change=change),self.assertRaises(ValueError):
                check({**self.current,"pair":{**self.current["pair"],**change}},self.before,self.facts,self.rev)
        for change in (dict(machine="other"),dict(bootID="other"),dict(nodeUID="new"),dict(state="held")):
            with self.subTest(change=change),self.assertRaises(ValueError):
                check(bind,self.current,{**self.facts,"nodes":[self.src,{**self.dst,**change}]},self.rev)
        with self.assertRaises(ValueError):
            check({**bind,"pair":{**bind["pair"],"port":19111}},self.current,self.facts,self.rev)

    def test_registration_confirms_signed_generation_and_peer(self):
        service = self.service
        p = self.current["pair"]
        cmd = service.fields("create-identity",p,self.src,"source",self.rev)
        raw = service.canonical(dict(cmd,issued=1,expires=2))
        data = dict(statement=enrollment.digest(raw),pair=enrollment.digest(service.canonical(p)),local=enrollment.digest(b"cert"),
                    boot=cmd["boot"],machine=cmd["machine"],head=self.rev,role="sender",state="identity-ready",
                    certificate=base64.b64encode(b"cert").decode())
        task = dict(id="t",status="completed",type=enrollment.PAIR,node_updater_id="source",machine_id=self.src["machine"],
                    cluster_node_name=self.src["node"],payload=dict(statement=base64.b64encode(raw).decode()),
                    result_message=json.dumps(data))
        self.assertEqual(service.confirm("sender",task,cmd),{**data,"task":"t"})
        for change in (dict(status="running"),dict(node_updater_id="receiver"),
                       dict(result_message=json.dumps({**data,"role":"receiver"})),
                       dict(result_message=json.dumps({**data,"local":"b"*64}))):
            with self.subTest(change=change),self.assertRaises(ValueError):
                service.confirm("sender",{**task,**change},cmd)

class HostOperationTests(unittest.TestCase):
    def setUp(self):
        from scripts import edge_host_operations as ops
        self.ops = ops
        self.host = {"node":"sender-a", "machine":"machine-a", "group":"group-a", "bootID":"boot"}
        self.identity = {"machine":"machine-a", "nodeUID":"uid-a", "bootHash":enrollment.digest(b"boot")}
        self.pair = {"action":"bind-peer", "members":{"sender":self.identity},
                     "pair":{"sender":"sender-a", "group":"group-a", "generation":2}}
        self.manifest = {"arch":"amd64", "files":{"bin/fugue-edge-host":"a"*64}}
        self.d = dict(self.identity, role="edge", action="inspect-inputs", generation=1, manager="a"*64,
                      engine="worker", core_ip="198.51.100.2", listen="198.51.100.1", revision="d"*40, run=7,
                      manifest="b"*64, attempt=1, archive="c"*64, gateway=ops.digest(ops.canonical(self.pair["pair"])))
        self.doc = dict(schema="fugue.edge-host-fleet/v1", generation=3, transition=self.d)
        self.expected = ops.fields(self.d,self.host,"updater-a","e"*40)
        self.expected["inputs"] = self.inputs(self.d)
        self.obs = dict(configuration="c"*64, gateway="d"*64,
                        observed=dict(state="unassigned", digest="f"*64,
                                      live=dict(machine="machine-a",boot="boot",role="edge",
                                                current=dict(generation=0,engine="off"))))

    def inputs(self, d):
        return self.ops.launch_inputs(d,self.host,self.pair,self.manifest,"example/service")

    def test_identity_and_address_scope(self):
        self.assertEqual(self.ops.transition(self.doc), self.d)
        for override in (dict(bootHash="0"*64), dict(gateway="b"*64), dict(manager="b"*64),
                         dict(core_ip=self.d["listen"]), dict(listen="127.0.0.1")):
            with self.subTest(override=override), self.assertRaises(ValueError):
                self.inputs(dict(self.d, **override))
        with self.assertRaises(ValueError):
            self.ops.transition(dict(self.doc, transition=dict(self.d, environment="arbitrary")))
        self.assertEqual(enrollment.capability("stage"),enrollment.OPERATION)
        with mock.patch.object(enrollment,"read",return_value=self.doc):
            self.assertEqual(enrollment.selected([str(enrollment.HOSTS)]),enrollment.HOSTS)
            with self.assertRaises(ValueError):
                enrollment.selected([str(enrollment.HOSTS),str(enrollment.CONFIG)])

    def test_tls_projection_is_pinned_and_cannot_name_an_arbitrary_path(self):
        ref = {"source": "11111111-2222-3333-4444-555555555555", "certificate":"e"*64}
        for source in (ref["source"], "selected"):
            intent = dict(self.d, platform=dict(ref, source=source))
            self.assertEqual(self.ops.transition(dict(self.doc,transition=intent)), intent)
            self.assertEqual(self.inputs(intent)["platform"], intent["platform"])
        for bad in (dict(ref,source="../file"), dict(ref,certificate="fed"), dict(ref,path="/file")):
            with self.subTest(ref=bad), self.assertRaises(ValueError):
                self.ops.transition(dict(self.doc,transition=dict(self.d,platform=bad)))

    def test_stage_needs_current_certificates_and_unchanged_receiver(self):
        inspected = self.obs
        proof = dict(publication="6"*64,expires="2026-01-01T00:00:00Z",
                     active=9,hosts=8,certificates=12,service_targets=10,control_targets=2)
        result = dict(staged=self.d["manifest"], configuration=inspected["configuration"],
                      predecessor=inspected["observed"]["digest"],cold=proof)
        def verify(data):
            self.ops.check_stage(dict(result=data),self.d,inspected,1000)
        verify(result)
        for override in (dict(certificates=7),dict(active=0),dict(service_targets=8),
                         dict(publication=""),dict(expires="1970-01-01T00:00:00Z")):
            with self.subTest(override=override), self.assertRaises(ValueError):
                verify(dict(result,cold=dict(proof,**override)))
        with self.assertRaises(ValueError):
            verify(dict(result,predecessor="0"*64))

    def test_inspection_cannot_authorize_a_different_receiver_or_skip_first_worker(self):
        statement = self.ops.canonical(dict(self.expected,issued=1000,expires=1800))
        result = dict(machine="machine-a",boot="boot",head="e"*40,action="inspect-inputs",
                      result=self.obs,statement=enrollment.digest(statement))
        task = dict(status="completed", type="operate-edge-host", id="task-a", machine_id="machine-a",
                    node_updater_id="updater-a", cluster_node_name="sender-a",result_message=json.dumps(result),
                    payload={"statement":base64.b64encode(statement).decode()})
        receipt = self.ops.confirm(task, self.expected)
        self.assertEqual(self.ops.inspection(receipt, self.expected),self.obs)
        with self.assertRaises(ValueError):
            self.ops.confirm(task,dict(self.expected,inputs=dict(self.expected["inputs"],generation=2)))
        with self.assertRaises(ValueError):
            self.ops.inspection(receipt,dict(self.expected,inputs=dict(self.expected["inputs"],engine="haproxy")))
        with self.assertRaises(ValueError):
            self.ops.inspection(receipt,dict(self.expected,boot="other-boot"))

    def test_preparation_signs_the_observed_configuration_without_withdrawal(self):
        private = enrollment.invoke("openssl","genpkey","-algorithm","ed25519")
        fields = dict(self.expected,action="stage",issued=1000,expires=1800)
        cmd = json.loads(base64.b64decode(self.ops.stage_command(fields, self.obs, private)))
        self.assertEqual(cmd["action"], "stage")
        r = cmd["release"]
        self.assertEqual((r["withdrawal"], r["predecessor"],r["configuration"]), ("","f"*64,"c"*64))
        original = r.pop("signature")
        ordered = {k:r[k] for k in ("schema","machine","boot","role","generation","engine","revision",
                                       "manifest","configuration","predecessor","withdrawal","issued","expires")}
        ordered["signature"] = ""
        data = (r["schema"]+"\n"+json.dumps(ordered,separators=(",",":"))).encode()
        self.assertEqual(original, enrollment.sign_bytes(data, private))
