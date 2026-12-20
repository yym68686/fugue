"""Exercise the authenticated enrollment boundary without touching a node."""
import base64
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import zipfile
from unittest import mock

from scripts import edge_host_enrollment as enrollment

TEST_ENVIRONMENT = "unit"


class PublicationBoundary(unittest.TestCase):
    def test_bound_receipt_supports_pair_or_single_issuer_and_rejects_drift(self):
        head = "1"*40
        repo = "owner/example"

        def load(receipt, *, extra=False, changes=None, count=1):
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as z:
                z.writestr("registration.json", json.dumps(receipt))
                if extra:
                    z.writestr("other.json", "{}")
            data = buf.getvalue()
            item = dict(name="edge-host-enrollment-7-1", id=51, expired=False,
                        workflow_run=dict(id=7, head_sha=head), digest="sha256:" + hashlib.sha256(data).hexdigest())
            item.update(changes or {})
            listing = json.dumps(dict(total_count=count, artifacts=[item]))
            with mock.patch.object(enrollment.evidence, "get", side_effect=[listing, data]) as get:
                observed = enrollment.download_receipt(repo, head, "7")
                self.assertEqual(get.call_args_list, [
                    mock.call(repo, "runs/7/artifacts?name=edge-host-enrollment-7-1"),
                    mock.call(repo, "artifacts/51/zip")])
                return observed

        for item in ({"head": head}, {"sender": {"head": head}, "receiver": {"head": head}}):
            self.assertEqual(load(item), item)
        for delta in (dict(expired=True), dict(name="different"), dict(digest="sha256:"+"0"*64),
                      dict(workflow_run=dict(id=8, head_sha=head)), dict(workflow_run=dict(id=7, head_sha="2"*40))):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                load({}, changes=delta)
        with self.assertRaisesRegex(ValueError, "unexpected enrollment"):
            load({}, extra=True)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            load({}, count=2)

    def test_runner_never_forwards_its_credential_to_storage(self):
        evidence = enrollment.evidence
        with mock.patch.dict(evidence.os.environ, GITHUB_TOKEN="unit-only"), mock.patch.object(evidence, "urlopen") as open_url:
            open_url.return_value.__enter__.return_value.read.return_value = b"evidence"
            self.assertEqual(evidence.get("owner/example", "artifacts/51/zip"), b"evidence")
            request = open_url.call_args.args[0]
            self.assertEqual(request.get_header("Authorization"), "Bearer unit-only")
            self.assertNotIn("Authorization", request.headers)
            open_url.return_value.__enter__.return_value.read.return_value = b"e" * ((2 << 20) + 1)
            with self.assertRaisesRegex(ValueError, "oversized"):
                evidence.get("owner/example", "artifacts/51/zip")

    def test_first_actual_main_push_owns_a_multi_commit_change(self):
        edit, pushed, later = "1"*40, "2"*40, "3"*40
        repo = "owner/example"
        run = dict(id=71, head_sha=pushed, head_branch="main", event="push", conclusion="success",
                   status="completed", run_attempt=1, head_repository=dict(full_name=repo),
                   path=".github/workflows/ci.yml")
        empty = dict(total_count=0, workflow_runs=[])

        def resolve(*runs):
            replies = [json.dumps(empty), json.dumps(dict(total_count=len(runs), workflow_runs=runs))]
            with mock.patch.object(enrollment, "last_edit", return_value=edit), \
                    mock.patch.object(enrollment, "invoke", return_value=(pushed+"\n"+later).encode()), \
                    mock.patch.object(enrollment.evidence, "get", side_effect=replies) as gh, \
                    mock.patch.object(enrollment, "download_receipt", return_value={"head":pushed}) as fetch:
                result = enrollment.published_receipt(repo,later,enrollment.HOSTS)
                self.assertEqual(gh.call_count,2)
                self.assertIn("head_sha="+edit,gh.call_args_list[0].args[1])
                self.assertIn("head_sha="+pushed,gh.call_args_list[1].args[1])
                fetch.assert_called_once_with(repo, pushed, "71")
                return result

        self.assertEqual(resolve(run),(pushed,{"head":pushed}))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            resolve(run,run)
        for change in (dict(conclusion="failure"), dict(run_attempt=2), dict(head_sha=later),
                       dict(event="pull_request"), dict(head_repository=dict(full_name="other/example"))):
            with self.subTest(change), self.assertRaises(ValueError):
                resolve(dict(run,**change))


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


class HostExitInspection(unittest.TestCase):
    def setUp(self):
        scripts = Path("internal/api/internal/nodeinstaller")
        self.env = {"__name__":"test_host"}
        for name in ("edge_host.py","edge_host_operation.py","edge_host_exit.py"):
            exec(compile((scripts/name).read_bytes(), name, "exec"), self.env)

    def test_restart_or_unreported_container_prevents_runtime_match(self):
        from scripts.edge_fleet_host import cluster_workloads
        pod = dict(metadata=dict(namespace="system", uid="pod"),
                   spec=dict(containers=[dict(name="edge")]),
                   status=dict(phase="Running", containerStatuses=[
                       dict(name="edge", ready=True, state=dict(running={}), containerID="containerd://"+"a"*64)]))
        sandbox = dict(metadata=pod["metadata"], state="SANDBOX_READY", id="sandbox")
        c = dict(metadata=dict(name="edge"), state="CONTAINER_RUNNING", podSandboxId="sandbox", id="a"*64,
                 labels={"io.kubernetes.pod.uid":"pod","io.kubernetes.pod.namespace":"system",
                         "io.kubernetes.container.name":"edge"})
        observed = self.env["workload_identity"]
        digest, uids = observed([sandbox], [c])
        self.assertEqual(uids, {"pod"})
        self.assertEqual(digest, cluster_workloads([pod]))
        changed, _ = observed([sandbox], [dict(c, id="b"*64)])
        self.assertNotEqual(digest, changed)
        with self.assertRaises(ValueError):
            observed([sandbox,dict(sandbox, id="another")], [c])
        pod["status"]["containerStatuses"][0]["ready"] = False
        self.assertEqual(cluster_workloads([pod]), "")

    def test_original_tuple_counts_public_flows_not_replies_or_expired_clients(self):
        count = self.env["public_flows"]
        lines = ["ipv4 2 tcp 6 30 ESTABLISHED src=192.0.2.2 dst=192.0.2.1 sport=8888 dport=443 src=10.0.0.2 dst=192.0.2.2 sport=18443 dport=8888",
                 "ipv4 2 tcp 6 30 ESTABLISHED src=192.0.2.1 dst=198.51.100.2 sport=7777 dport=443 src=198.51.100.2 dst=192.0.2.1 sport=443 dport=7777",
                 "ipv4 2 udp 17 120 src=192.0.2.2 dst=192.0.2.1 sport=8888 dport=443 src=10.0.0.2 dst=192.0.2.2 sport=443 dport=8888",
                 "ipv4 2 tcp 6 30 TIME_WAIT src=192.0.2.2 dst=192.0.2.1 sport=8888 dport=80",
                 "ipv4 2 tcp 6 90 ESTABLISHED src=192.0.2.2 dst=192.0.2.1 sport=8888 dport=2201"]
        self.assertEqual(count(lines, "192.0.2.1", {2201}), dict(tcp=1, quic_mappings=1, ssh=1))
        with self.assertRaises(KeyError):
            count(["ipv4 2 tcp 6 30 ESTABLISHED truncated"], "192.0.2.1", {2201})

    def test_missing_receipt_is_a_named_stop_with_no_mutation(self):
        scope = self.env
        scope["staged_selection"] = mock.Mock(side_effect=FileNotFoundError)
        scope["bootstrap_ready"] = mock.Mock()
        result = scope["exit_inventory"]({"inputs": {}}, {})
        self.assertEqual(result["blocked"], "staged_generation")
        scope["bootstrap_ready"].assert_not_called()

    def test_first_assignment_requires_an_unassigned_manager_not_an_interrupted_service(self):
        from scripts.edge_host_operations import exit_verdict
        owner = dict(role="edge", machine="machine-b", boot="boot-b")
        live = dict(owner, current=dict(engine="off", generation=0))
        launch = dict(engine="worker", generation=1, revision="a"*40, manifest="b"*64)
        control = dict(owner, inputs=launch, issued=20, expires=60)
        status = dict(state="unassigned", digest="d"*64, live=live)
        row = dict(workloads="a"*64, mounts="b"*64, pods=1, components=dict(edge=1), roles=dict(edge=True), dependencies=[])
        data = dict(at=22, observed=status, blocked="", staged=dict(launch, configuration="c"*64),
                    management="e"*64, agent=dict(identity="f"*64, killall="b"*64),
                    runtime=dict(workloads=row["workloads"], mounts=row["mounts"], pods=1, containers=1),
                    ssh=dict(routes=0), flows=dict(ssh=0, tcp=0),
                    activity=dict(ssh=0, quic=0, requests=0, tcp=0))
        self.assertEqual(exit_verdict(data, row, control), "withdrawal_required")
        self.assertEqual(exit_verdict(data, dict(row, workloads="9"*64), control), "runtime_changed")
        self.assertEqual(exit_verdict(data, dict(row, mounts="d"*64), control), "storage_changed")
        status["live"] = dict(live, vacant=True, current=dict(engine="worker", generation=1))
        self.assertEqual(exit_verdict(data, row, control), "host_assigned")
        status["live"] = dict(live, invocation="unknown")
        self.assertEqual(exit_verdict(data, row, control), "host_assigned")

    def test_no_connections_requires_present_counters_and_every_front_slot(self):
        total = self.env["metric_total"]
        body = 'clients{slot="a"} 0\nclients{slot="b"} 5\nclients_ready 13\n'
        self.assertEqual(total(body,"clients"), 5)
        for sample in ("", "clients 1.5", "clients -1", "clients_missing 0"):
            with self.subTest(sample=sample), self.assertRaises(ValueError):
                total(sample, "clients")

    def test_zero_ssh_application_count_cannot_mask_an_open_kernel_connection(self):
        self.env["inspect_command"] = mock.Mock(side_effect=[
            'LISTEN 0 256 *:7836 *:* users:(("ssh-front",pid=256,fd=4))\n'
            'LISTEN 0 256 *:2202 *:* users:(("ssh-front",pid=256,fd=5))',
            '0 0 192.0.2.1:2202 192.0.2.2:41000 users:(("ssh-front",pid=256,fd=8))'])
        status = dict(status="ok", instance_uid="instance", active_conns=0, listeners=1)
        self.assertEqual(self.env["ssh_activity"](status,"instance","256",(),{2202}), 1)
        with self.assertRaises(ValueError):
            self.env["ssh_activity"](status,"changed","256",(),{2202})

    def test_idle_front_emits_only_type_and_still_needs_process_and_kernel_confirmation(self):
        key = "fugue_edge_front_tcp_active_connections"
        data = 'fugue_edge_front_info{component="front"} 1\n# TYPE '+key+' gauge\n'
        sample = self.env["front_activity"]
        kernel = mock.Mock(return_value=({8080, 8443}, 0))
        self.env["tcp_activity"] = kernel
        self.assertEqual(sample(data,"100",()),0)
        self.assertEqual(sample(data+key+'{slot="a"} 3\n',"100",()),3)
        kernel.return_value = ({8080, 8443}, 2)
        self.assertEqual(sample(data,"100",()),2)
        with self.assertRaises(ValueError):
            sample(data.splitlines()[0],"100",())
        kernel.return_value = ({8080}, 0)
        with self.assertRaises(ValueError):
            sample(data,"100",())

    def test_declared_host_mount_requires_its_owner_and_read_only_root(self):
        bind = self.env["bind_inventory"]
        mount = dict(name="root", mountPath="/host", readOnly=True)
        container = dict(name="edge-image-gc", volumeMounts=[mount])
        spec = dict(containers=[container], volumes=[dict(name="root",hostPath={"path":"/"})])
        pod = dict(metadata=dict(uid="pod"),spec=spec)
        self.assertEqual(bind([pod],"group"), self.env["workload_digest"]([
            ("pod","edge-image-gc","/","/host",True)]))
        for other in (dict(mount,readOnly=False), dict(mount,subPath="etc"),dict(mount,mountPath="/other")):
            container["volumeMounts"] = [other]
            with self.assertRaises(ValueError):
                bind([pod],"group")
        container.update(name="edge",volumeMounts=[mount])
        with self.assertRaises(ValueError):
            bind([pod],"group")
        spec["volumes"] = [dict(name="root", persistentVolumeClaim=dict(claimName="storage"))]
        with self.assertRaises(ValueError):
            bind([pod],"group")
