import copy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import edge_fleet_gateway as gateway
from scripts import reconcile_edge_fleet as fleet
from scripts import edge_fleet_gateway_access as access
from scripts.edge_fleet import COMPONENT, GROUP, NODE, SLOT


TEST_ENVIRONMENT = "unit"


class PrivateReceiverTests(unittest.TestCase):
    def setUp(self):
        self.key = {"node":"worker-a","group":"group-a","nodeUID":"33333333-2222-1111-2222-111111111111"}
        self.binding = dict(self.key,pair="1"*64,configuration="2"*64)
        self.policy = {"rollout":{"gateways":[self.binding]}}
        self.spec = {"containers":[{"name":"edge","env":[],"volumeMounts":[]},{"name":"caddy"}],
                     "volumes":[{"name":"data","emptyDir":{}}]}

    def test_same_group_does_not_authorize_another_host(self):
        gateway.validate([self.binding])
        self.assertIsNone(gateway.assignment(self.policy,dict(self.key,node="worker-b")))
        for change in [dict(group="other"),dict(nodeUID="other")]:
            with self.assertRaises(ValueError):
                gateway.assignment(self.policy,dict(self.key,**change))
        for invalid in [[self.binding,self.binding],[dict(self.binding,pair="../gateway")]]:
            with self.assertRaises(ValueError):
                gateway.validate(invalid)

    def test_exact_immutable_binding_and_removal_on_slot_reuse(self):
        spec = copy.deepcopy(self.spec)
        self.assertFalse(gateway.matches(self.binding,spec))
        gateway.configure(spec,self.binding)
        self.assertTrue(gateway.matches(self.binding,spec))
        self.assertFalse(gateway.matches(None,spec))
        self.assertFalse(gateway.matches(dict(self.binding,pair="f"*64),spec))
        self.assertFalse(gateway.matches(dict(self.binding,configuration="c"*64),spec))
        self.assertEqual(spec["volumes"][1]["hostPath"]["type"],"Directory")
        self.assertEqual(spec["containers"][1],self.spec["containers"][1])
        self.assertTrue(spec["containers"][0]["volumeMounts"][0]["readOnly"])
        gateway.configure(spec,None)
        self.assertEqual(self.spec,spec)

    def test_public_observer_uses_only_the_declared_peer(self):
        # The address is never taken from a request or resolved using DNS.
        for addr in (None, "::ffff:808:808", "127.0.0.1", "10.0.0.5", "100.64.0.1", "169.254.1.1", "255.255.255.255", "::1", "ff02::1"):
            with self.subTest(address=addr), self.assertRaises(ValueError):
                gateway.validate([dict(self.binding,publicPeer=addr)])
        desired = dict(self.binding,publicPeer="2001:4860:4860::8888")
        gateway.validate([desired])
        gateway.configure(self.spec,desired)
        self.assertTrue(gateway.matches(desired,self.spec))
        self.assertFalse(gateway.matches(self.binding,self.spec))
        gateway.configure(self.spec,self.binding)
        self.assertFalse(gateway.matches(desired,self.spec))

    def test_sidecar_does_not_receive_private_key(self):
        gateway.configure(self.spec,self.binding)
        self.spec["containers"][1]["volumeMounts"]=self.spec["containers"][0]["volumeMounts"]
        with self.assertRaisesRegex(ValueError,"Edge container"):
            gateway.matches(self.binding,self.spec)

    def test_network_access_is_private_local_and_scoped_to_one_controller(self):
        v = dict(self.key,namespace="example",active={"active_slot":"b"})
        v["worker"]={"metadata":{"labels":{NODE:v["node"],GROUP:v["group"],SLOT:"b",COMPONENT:"worker"},
                   "ownerReferences":[{"controller":True,"kind":"DaemonSet","apiVersion":"apps/v1",
                                       "name":"released","uid":"worker-uid"}]}}
        pair=dict(receiver_ip="100.64.1.2",sender_ip="100.64.1.1",port=8443)
        binding={"action":"bind-peer","pair":pair}
        previous=dict(schema=access.SCHEMA,generation=0)
        d=dict(previous,generation=1,action="publish",pair=access.digest(access.canonical(pair)),worker={})
        self.assertEqual(access.transition(previous,d,binding),pair)
        other=dict(pair,receiver_ip="203.0.113.3")
        with self.assertRaises(ValueError):
            access.transition(previous,d,dict(binding,pair=other))
        grant,service=access.resources(v,pair,d["pair"])
        self.assertEqual(grant["spec"]["ingress"],[{"from":[{"ipBlock":{"cidr":"100.64.1.1/32"}}],
                                                    "ports":[{"protocol":"TCP","port":8443}]}])
        spec = service["spec"]
        self.assertEqual(spec["selector"],v["worker"]["metadata"]["labels"])
        self.assertEqual(spec["externalIPs"],["100.64.1.2"])
        self.assertEqual(spec["externalTrafficPolicy"],"Local")
        self.assertEqual(spec["type"],"ClusterIP")
        self.assertEqual(service["metadata"]["ownerReferences"][0]["uid"],"worker-uid")
        with self.assertRaisesRegex(ValueError,"already assigned"):
            access.collision_free(service,[service])
        with self.assertRaisesRegex(ValueError,"different receiver"):
            access.verify_service(service,dict(service,spec=dict(spec,externalTrafficPolicy="Cluster")))
        access.verify_service(service,dict(service,spec=dict(spec,clusterIP="10.0.1.3")))


    def test_completed_handoff_allows_access_but_unresolved_worker_does_not(self):
        row = dict(self.key, reason="verified", next="observe", selection="digest", witness={"proof":"hash"})
        access.eligible(None, row, self.key)
        access.eligible({"phase":"verified"}, row, self.key)
        for phase in ("applying", "blocked", "external_pending", "prepare_blocked"):
            with self.assertRaisesRegex(ValueError,"unresolved"):
                access.eligible({"phase":phase}, row, self.key)
        for bad in (None, dict(row, reason="observation_failed"), dict(row,nodeUID="changed"),
                    dict(row, next="release_listener"),dict(row,witness=None)):
            with self.assertRaisesRegex(ValueError, "convergence"):
                access.eligible(None, bad, self.key)

    def test_sender_gate_tracks_actual_owner_cache_expiry_and_drained_invocation(self):
        import os
        from scripts import reconcile_edge_fleet as fleet

        sender = {"machine": "host-a", "nodeUID": "uid-a"}
        binding = {"pair": {"sender": "node-a"}, "members": {"sender": sender}}
        intent = dict(sender, action="verify-host", engine="worker", generation=3, revision="a"*40,
                      manifest="b"*64, detachment="c"*40, fence="d"*64,
                      gateway=access.digest(access.canonical(binding["pair"])))
        live = dict(machine="host-a", boot="boot-a", role="edge", sockets="e"*64, invocation="f"*32,
                    current=access.host.selection(intent, "1"*64), started=126)
        selected = dict(state="committed", live=live)
        activity = dict(draining=True, invocation=live["invocation"], tcp=0, quic=0, requests=0)
        commit = "2"*40
        observation = dict(state="isolated", observed=selected, activity=activity)
        prior = dict(machine="host-a", head=commit, action="verify-host", selected=selected, boot="boot-a",
                     public={"announcement": ""}, detachment=intent["detachment"], fence=intent["fence"],
                     leases=dict(selection_gone=105, advertisement_expires=165, dns_expires=290),
                     receipts=[dict(head=commit, action="inspect-fence", result=observation)])
        with (patch.dict(os.environ, FUGUE_FLEET_COMMIT="3"*40, FUGUE_FLEET_REPOSITORY="example/edge"),
              patch.object(access.host, "read"), patch.object(access.host, "transition", return_value=intent),
              patch.object(access, "last_edit", return_value=commit) as last,
              patch.object(access.host, "published_receipt", return_value=(commit, prior)) as published):
            def state(now=300):
                return access.sender_window(binding, now)["state"]

            self.assertEqual(state(289), "gateway_sender_cache_live")
            accepted = access.sender_window(binding, 290)
            self.assertEqual(accepted["state"], "drained")
            self.assertEqual(accepted["head"], commit)
            self.assertEqual(accepted["receipt"], access.digest(access.canonical(prior)))
            action = {"next": "handoff_worker", "gatewaySender": accepted}
            later = dict(accepted, receipt="4"*64)
            self.assertNotEqual(fleet.fingerprint(action), fleet.fingerprint(dict(action, gatewaySender=later)))
            prior["leases"]["advertisement_expires"] = 301
            self.assertEqual(state(), "gateway_sender_cache_live")
            for field in ("quic", "tcp", "requests"):
                with self.subTest(field=field), patch.dict(activity, {field: 1}):
                    observed = access.sender_window(binding, 500)
                    self.assertEqual(observed["state"], "gateway_sender_draining")
                    self.assertEqual(observed["withdrawal"][field], 1)
                    self.assertFalse(observed["withdrawal"]["idle"])
                    self.assertEqual(observed["deadline"], 301)
            for field, value in (("quic", False), ("tcp", -1), ("requests", "0"),
                                 ("draining", False), ("invocation", "5"*32)):
                with self.subTest(field=field), patch.dict(activity, {field:value}):
                    with self.assertRaisesRegex(ValueError, "not drained"):
                        state()
            for fields in (dict(head="6"*40), dict(fence="7"*64), dict(boot="boot-b"),
                           dict(public={"announcement": "h3"})):
                with self.subTest(fields=fields), patch.dict(prior, fields):
                    with self.assertRaises(ValueError):
                        state()
            with patch.dict(prior, admission={}):
                self.assertEqual(state(500), "gateway_sender_not_withdrawn")
            published.reset_mock()
            for fields in (dict(action="resume-host"), dict(nodeUID="uid-b")):
                with patch.dict(intent, fields):
                    self.assertEqual(state(500), "gateway_sender_not_withdrawn")
            last.return_value = os.environ["FUGUE_FLEET_COMMIT"]
            self.assertEqual(state(500), "gateway_sender_not_withdrawn")
            published.assert_not_called()

    def test_explicit_worker_handoff_respects_the_same_private_route_as_reconciliation(self):
        cfg = dict(self.key, namespace="control", expected={"generation": 7},
                   candidate={"source": "b"*40, "imageDigest": "sha256:"+"c"*64, "slot": "b"},
                   evidenceProtocol="independent_canary_v1", fixedRotation=True)
        policy = dict(self.policy, namespace=cfg["namespace"])
        view = dict(self.key, active=cfg["expected"])
        slot = {"present": True, "slot": "b", "compatible": True,
                "version": {"revision": cfg["candidate"]["source"], "digest": cfg["candidate"]["imageDigest"]}}
        with (patch.object(fleet, "current", return_value=(view, {})) as current,
              patch.object(access, "receiver_window") as window,
              patch.object(fleet.workers, "slot_state", return_value=slot) as candidate):
            for state in ("gateway_sender_not_withdrawn", "gateway_sender_draining",
                          "gateway_sender_cache_live", "gateway_evidence_unavailable", "gateway_selection_pending"):
                window.return_value = {"state": state}
                with self.subTest(state=state), self.assertRaisesRegex(ValueError, state):
                    fleet.require_handoff_window(policy, cfg)
            candidate.assert_not_called()
            window.return_value = {"state": "drained"}
            fleet.require_handoff_window(policy, cfg)
            current.assert_called_with(policy, self.key)
            window.assert_called_with(policy, view, "handoff_worker")
            self.assertEqual(candidate.call_count, 1)
            for change in (dict(slot="a"), dict(compatible=False), dict(version={}), dict(present=False)):
                with patch.dict(slot, change), self.assertRaises(ValueError):
                    fleet.require_handoff_window(policy, cfg)
            for change in (dict(group="wrong"), dict(namespace="old"), dict(expected={}),
                           dict(fixedRotation=False), dict(evidenceProtocol="old")):
                with patch.dict(cfg, change), self.assertRaises(ValueError):
                    fleet.require_handoff_window(policy, cfg)

    def test_unpaired_worker_needs_no_gateway_or_extra_cluster_read(self):
        with patch.object(fleet, "current") as current:
            fleet.require_handoff_window(self.policy, dict(self.key, node="other"))
            current.assert_not_called()

    def test_receiver_cannot_reclaim_the_slot_still_owning_the_private_endpoint(self):
        pair = {"sender": "node-b", "receiver": self.key["node"]}
        digest = access.digest(access.canonical(pair))
        desired = dict(action="publish", worker={"podUID":"former"}, pair=digest)
        binding = dict(pair=pair, action="bind-peer")
        self.binding["pair"] = digest
        with (patch.object(access.host, "read", side_effect=lambda path: desired if path == access.ACCESS else binding),
              patch.object(access, "worker_identity", return_value={"podUID":"next"}) as worker,
              patch.object(access, "scope") as scope, patch.object(access, "sender_window") as sender):
            self.assertIsNone(access.receiver_window({}, self.key, "handoff_worker"))
            for action in ("release_worker", "handoff_worker"):
                self.assertEqual(access.receiver_window(self.policy, self.key, action),
                                 {"state":"gateway_selection_pending"})
            scope.assert_not_called()
            sender.assert_not_called()
            worker.return_value = desired["worker"]
            self.assertIsNone(access.receiver_window(self.policy, self.key, "release_worker"))
            sender.assert_not_called()
            sender.return_value = {"state": "gateway_sender_not_withdrawn"}
            self.assertEqual(access.receiver_window(self.policy, self.key, "handoff_worker"), sender.return_value)
            sender.assert_called_once()
            sender.side_effect = OSError("read failed")
            self.assertEqual(access.receiver_window(self.policy, self.key, "handoff_worker"),
                             {"state": "gateway_evidence_unavailable", "error": "OSError"})

    def test_restarted_receiver_requires_a_continuous_release_and_never_mutates_the_route(self):
        pair = dict(receiver=self.key["node"], group=self.key["group"], sender_ip="100.64.0.1",
                    receiver_ip="100.64.0.2", port=18200)
        uid = self.key["nodeUID"]
        peer = dict(action="bind-peer", pair=pair, members={"receiver":{"nodeUID":uid}})
        self.binding["pair"] = access.digest(access.canonical(pair))
        spec = copy.deepcopy(self.spec)
        gateway.configure(spec, self.binding)
        version = dict(revision="a"*40, digest="sha256:"+"b"*64)
        image = "registry.example/worker@" + version["digest"]
        started = "2026-01-01T02:00:00Z"
        statuses = []
        for c in spec["containers"]:
            c["image"] = image
            statuses.append(dict(name=c["name"], containerID=c["name"], imageID=image, ready=True, restartCount=0,
                                 state={"running":{"startedAt":started}}))
        caddy = statuses[1]
        terminated = dict(containerID="old-caddy", finishedAt="2026-01-01T01:59:59Z")
        caddy.update(restartCount=1, lastState={"terminated":terminated})
        owner = dict(controller=True, kind="DaemonSet", apiVersion="apps/v1", name="worker", uid="controller")
        labels = {NODE:self.key["node"], GROUP:self.key["group"], SLOT:"a", COMPONENT:"worker"}
        meta = dict(uid="pod", name="worker-a", labels=labels, ownerReferences=[owner],
                    annotations={"fugue.pro/source-commit":version["revision"]})
        pod = dict(metadata=meta, spec=spec, status=dict(phase="Running", containerStatuses=statuses))
        view = dict(self.key, namespace="test", active=dict(generation=11, active_slot="a"), worker=pod,
                    local=[pod], versions={"worker":version})
        worker = access.worker_identity(view)
        old_process = access.handoff.worker_process_digest("edge", "old-caddy")
        pins = dict(serviceUID="11223344-0000-0000-0000-abcdefabcdef",
                    networkPolicyUID="11223344-1111-1111-1111-abcdefabcdef")
        previous = dict(schema=access.SCHEMA, action="publish", generation=3, pair=self.binding["pair"],
                        worker=dict(worker, process=old_process))
        desired = dict(previous, generation=4, worker=worker, replace=pins)
        with self.assertRaises(ValueError):
            access.transition(previous, dict(previous, generation=4, worker=worker), peer)
        for change in ({"podUID":"other"}, {"controllerUID":"other"}, {"digest":"sha256:"+"c"*64},
                       {"revision":"d"*40}, {"process":old_process}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                access.transition(previous, dict(desired, worker=dict(worker, **change)), peer)

        grant, service = access.resources(view, pair, desired["pair"])
        grant["metadata"] = dict(grant["metadata"], uid=pins["networkPolicyUID"])
        service["metadata"] = dict(service["metadata"], name="stable", uid=pins["serviceUID"])
        endpoint = {"conditions":{"ready":True}, "targetRef":{"uid":meta["uid"]}}
        view.update(services=[service], endpoints=[dict(
            metadata=dict(labels={"kubernetes.io/service-name":"stable"}, ownerReferences=[dict(uid=pins["serviceUID"])]),
            endpoints=[endpoint])])
        row = dict(self.key, reason="verified", next="observe", capabilities={"workerAuthorities":True},
                   selection="listeners", witness=dict(host="health.example.test", proof="root", body="ok", altSvc="h3"))
        policy = dict(self.policy, namespace="test")
        state = dict(nodes={uid:row}, attempts={})
        release = dict(workerTarget=dict(self.key, scope="node", slot="a"))
        head = "c"*40
        receipts = {}

        def inventory(kind, *args):
            return {"services":[service], "networkpolicies":[grant]}[kind]

        with tempfile.TemporaryDirectory() as work:
            path = Path(work)
            (path/"access").write_text(json.dumps(desired))
            (path/"pairing").write_text(json.dumps(peer))
            with (patch.object(access, "ACCESS", path/"access"), patch.object(access, "PAIRING", path/"pairing"),
                  patch.object(access.subprocess, "check_output", return_value=json.dumps(previous).encode()),
                  patch.object(access.release, "command", side_effect=lambda cmd:head if cmd[1]=="rev-parse" else str(path/"access")),
                  patch.object(access.workers, "verified_worker", return_value=(release, {}, None)),
                  patch.object(access.access, "verified_policy", return_value=({"uid":"policy"}, None)),
                  patch.object(access, "sender_window", return_value={"state":"drained"}) as sender,
                  patch.object(access.access, "create") as create_grant,
                  patch.object(access, "select_receiver") as move_service):
                plan = access.prepare(policy, state, {uid:view}, "reader", base="b"*40, head=head, list_items=inventory)
                archived = json.loads(json.dumps(plan))

                def observe():
                    access.publish(policy, state, SimpleNamespace(work=path, probe="probe", tool="reader"), archived,
                                   head=head, current=lambda *_:(view, row["capabilities"]), decide=lambda *_:row,
                                   list_items=inventory, write=lambda name, result:receipts.update({name.name:result}))

                source = grant["spec"]["ingress"][0]["from"][0]["ipBlock"]
                for obj, change in [(caddy, {"lastState":{}}), (terminated, {"containerID":"unrelated"}),
                                    (terminated, {"finishedAt":"2026-01-01T02:01:00Z"}),
                                    (caddy, {"containerID":"changed-again"}), (caddy, {"ready":False}),
                                    (caddy, {"imageID":"other"}), (endpoint["conditions"], {"ready":False}),
                                    (source, {"cidr":"0.0.0.0/0"}), (service["metadata"], {"uid":"other"}),
                                    (grant["metadata"], {"uid":"other"}), (sender.return_value, {"state":"busy"})]:
                    with self.subTest(change=change), patch.dict(obj, change), self.assertRaises(ValueError):
                        observe()
                self.assertFalse(receipts)
                observe()
                self.assertEqual(receipts, {"gateway-selected.json":dict(
                    pins, worker=worker, head=head, service="stable", pair=previous["pair"])})
                create_grant.assert_not_called()
                move_service.assert_not_called()

    def test_private_service_moves_once_only_from_the_drained_receiver(self):
        pair = dict(receiver_ip="100.64.1.2", sender_ip="100.64.1.1", port=8443)
        binding = {"action": "bind-peer", "pair": pair}
        pair_hash = access.digest(access.canonical(pair))

        def view(slot):
            name = "worker-" + slot
            labels = {NODE: self.key["node"], GROUP: self.key["group"], SLOT: slot, COMPONENT: name}
            owner = dict(controller=True, kind="DaemonSet", apiVersion="apps/v1", name=name, uid="owner-" + slot)
            pod = {"metadata": {"uid": "pod-" + slot, "labels": labels, "ownerReferences": [owner]}}
            return dict(self.key, namespace="test", active={"active_slot": slot}, worker=pod)

        old, new = view("a"), view("b")
        previous = dict(schema=access.SCHEMA, action="publish", generation=7, pair=pair_hash,
                        worker=dict(podUID="pod-a", controllerUID="owner-a", process="proc-a",
                                    activation=11, revision="a" * 40, digest="sha256:" + "b" * 64))
        pins = dict(serviceUID="11223344-0000-0000-0000-abcdefabcdef",
                    networkPolicyUID="11223344-1111-1111-1111-abcdefabcdef")
        desired = dict(previous, generation=8, worker=dict(activation=12, controllerUID="owner-b"), replace=pins)
        self.assertEqual(access.transition(previous, desired, binding), pair)
        for changed in (dict(previous, pair="0"*64), dict(previous, worker=desired["worker"])):
            with self.assertRaises(ValueError):
                access.transition(changed, desired, binding)

        grant, live = access.resources(old, pair, pair_hash)
        grant["metadata"] = dict(grant["metadata"], uid=pins["networkPolicyUID"])
        # Subsequent handoffs keep the Service name issued at first install.
        live["metadata"] = dict(live["metadata"], name="private", uid=pins["serviceUID"], resourceVersion="23")
        label = {"kubernetes.io/service-name": "private"}
        endpoint = {"conditions": {"ready": True}, "targetRef": {"uid": "pod-a"}}
        slices = [{"metadata": {"labels": label, "ownerReferences": [{"uid": pins["serviceUID"]}]},
                   "endpoints": [endpoint]}]
        new.update(services=[live], endpoints=slices, local=[old["worker"], new["worker"]])
        expected = dict(old["active"], generation=11, worker_source_commit="a"*40,
                        worker_image_digest="sha256:"+"b"*64)
        journal = dict(expected=expected, predecessor_worker_uid="pod-a", predecessor_process="proc-a")
        with (patch.object(access.parking, "Cluster"),
              patch.object(access.workers, "head", return_value=({"journalDigest": "proof"}, journal)) as head,
              patch.object(access.handoff, "worker_process", return_value="proc-a") as process):
            prior = access.predecessor(new, pair, previous, pins, [grant])
            self.assertEqual(prior["uid"], pins["serviceUID"])
            for attr in ("serviceUID", "networkPolicyUID"):
                with self.subTest(attr=attr), self.assertRaises(ValueError):
                    access.predecessor(new, pair, previous, dict(pins, **{attr: "unrelated"}), [grant])
            wider = copy.deepcopy(grant)
            wider["spec"]["ingress"][0]["from"][0]["ipBlock"]["cidr"] = "0.0.0.0/0"
            with self.assertRaises(ValueError):
                access.predecessor(new, pair, previous, pins, [wider])
            process.return_value = "restarted"
            with self.assertRaises(ValueError):
                access.predecessor(new, pair, previous, pins, [grant])
            process.return_value = "proc-a"
            head.return_value = None
            with self.assertRaises(ValueError):
                access.predecessor(new, pair, previous, pins, [grant])

        _, target = access.resources(new, pair, pair_hash)
        target["metadata"] = dict(target["metadata"], name=prior["name"])
        access.collision_free(target, [live], prior)
        other = dict(live, metadata=dict(live["metadata"], uid="someone-else"))
        with self.assertRaises(ValueError):
            access.collision_free(target, [live, other], prior)
        moved = copy.deepcopy(target)
        moved["metadata"]["uid"] = prior["uid"]
        with patch.object(access.transport, "kubectl", return_value=moved) as api:
            access.select_receiver(target, prior, preview=True)
            access.select_receiver(target, prior, preview=False)
            first, second = api.call_args_list
            self.assertIn("--dry-run=server", first.args)
            self.assertNotIn("--dry-run=server", second.args)
            self.assertEqual(first.kwargs, second.kwargs)
            patch_data = json.loads(first.kwargs["body"])
            tests = {p["path"]: p["value"] for p in patch_data if p["op"] == "test"}
            self.assertEqual(tests, {"/metadata/uid": pins["serviceUID"], "/metadata/resourceVersion": "23",
                                     "/spec/selector": prior["selector"], "/metadata/ownerReferences": prior["owners"]})
            changed = {p["path"] for p in patch_data if p["op"] != "test"}
            self.assertEqual(changed, {"/spec/selector", "/metadata/ownerReferences"})
            api.return_value = live
            with self.assertRaises(ValueError):
                access.select_receiver(target, prior, preview=False)

    def test_transfer_waits_for_unique_new_endpoint_and_checks_the_new_grant_by_name(self):
        key = self.key
        desired = {"pair": "test-pair", "worker": {"podUID": "pod-new"},
                   "replace": {"serviceUID": "stable", "networkPolicyUID": "old-grant"}}
        grant = {"metadata": {"name": "controller-new"}, "spec": {"policyTypes": ["Ingress"]}}
        service = {"metadata": {"name": "private-initial", "namespace": "test"},
                   "spec": {"externalIPs": ["100.64.1.2"], "ports": [{"port": 8443}], "selector": {"app": "new"}}}
        live = dict(service, metadata=dict(service["metadata"], uid="stable"))
        issued = dict(grant, metadata=dict(grant["metadata"], uid="new-grant"))
        former = {"uid": "stable", "resourceVersion": "7"}
        plan = dict(key=key, base="base", desired=desired, grant=grant, service=service, former=former)
        old = {"targetRef": {"uid": "pod-old"}, "conditions": {"ready": True}}
        new = {"targetRef": {"uid": "pod-new"}, "conditions": {"ready": True}}
        def slices(*endpoints):
            return [{"metadata": {"labels": {"kubernetes.io/service-name": "private-initial"},
                                  "ownerReferences": [{"uid": "stable"}]}, "endpoints": endpoints}]
        pod = {"metadata": {"uid": "pod-new", "labels": {"app": "new"}}}
        v = dict(worker=pod, services=[live], local=[pod], endpoints=slices(new))
        samples = [slices(old), slices(old, new), slices(new)]
        receipts = {}

        def query(kind, *args):
            if kind == "endpointslices":
                return samples.pop(0)
            if kind == "networkpolicies":
                if "--field-selector" in args:
                    self.assertEqual(args[-1], "metadata.name=controller-new")
                return [issued]
            self.assertEqual(kind, "services")
            return [live]

        def execute():
            access.publish({"namespace": "test"}, {"attempts": {}}, SimpleNamespace(tool="", probe="", work=Path(".")),
                           plan, head="revision", current=lambda *_: (v, {"ok": True}), decide=lambda *_: {},
                           list_items=query, write=lambda name, record: receipts.update({name.name: record}))

        with (patch.object(access, "prepare", return_value=plan),
              patch.object(access, "scope", return_value=key),
              patch.object(access, "PAIRING") as pairing,
              patch.object(access.access, "create", return_value="new-grant"),
              patch.object(access, "predecessor", return_value=dict(former, resourceVersion="8")) as check,
              patch.object(access, "select_receiver", return_value=live) as select,
              patch.object(access.time, "sleep")):
            pairing.read_bytes.return_value = b'{"pair":{}}'
            with self.assertRaisesRegex(ValueError, "predecessor changed"):
                execute()
            select.assert_not_called()
            self.assertEqual(set(receipts), {"gateway-granted.json"})
            check.return_value = former
            execute()
            select.assert_called_once_with(service, former, preview=False)
            self.assertFalse(samples)
            self.assertEqual(receipts["gateway-selected.json"]["serviceUID"], "stable")
            self.assertEqual(receipts["gateway-selected.json"]["networkPolicyUID"], "new-grant")

    def test_execution_reobserves_receiver_after_engine_reset_before_any_write(self):
        from scripts import reconcile_edge_fleet as fleet
        key=self.key
        uid=key["nodeUID"]
        pair=dict(receiver=key["node"], group=key["group"], sender_ip="100.64.0.1",
                  receiver_ip="100.64.0.2", port=18200)
        peer=dict(action="bind-peer", pair=pair, members={"receiver":{"nodeUID":uid}})
        previous=dict(schema=access.SCHEMA,generation=1)
        desired=dict(previous,generation=2,action="publish",pair=access.digest(access.canonical(pair)),worker={})
        view=dict(key, namespace="test",active={"active_slot":"a"},worker={},local=[],endpoints=[])
        grant={"metadata":{"name":"gateway"}}
        service={"metadata":{"name":"gateway"},"spec":{"externalIPs":[pair["receiver_ip"]],"ports":[{"port":18200}]}}
        row=dict(key, reason="verified", next="observe", capabilities={"workerAuthorities":True},selection="listener-a",
                 witness=dict(proof="root",body="ok",host="health.example.test",altSvc="h3"))
        policy=dict(self.policy,namespace="test",generation=1,features={},target={})
        planned={"nodes":{uid:row},"attempts":{}}
        head="c"*40
        def live(policy, key):
            return view, row["capabilities"]
        def items(*args):
            return []
        def run(archived, current_row, restored):
            access.publish(policy, restored,args,archived,head=head,current=live,
                           decide=lambda policy,v,caps,prior,probe:current_row,list_items=items,write=fleet.write)
        with tempfile.TemporaryDirectory() as work:
            path=Path(work)
            args=SimpleNamespace(tool="tool", probe="probe", work=path)
            (path/"access").write_text(json.dumps(desired))
            (path/"pairing").write_text(json.dumps(peer))
            target=dict(key,scope="node",slot="a")
            with (patch.object(access,"ACCESS",path/"access"),patch.object(access,"PAIRING",path/"pairing"),
                  patch.object(access.subprocess,"check_output",return_value=json.dumps(previous).encode()),
                  patch.object(access.release,"command",side_effect=lambda cmd:head if cmd[1]=="rev-parse" else str(path/"access")),
                  patch.object(access.workers,"verified_worker",return_value=({"workerTarget":target},{},None)),
                  patch.object(access,"scope",return_value=key),patch.object(access,"resources",return_value=(grant,service)),
                  patch.object(access.access,"verified_policy",return_value=({"uid":"net"},None)),
                  patch.object(access.access,"create") as create_grant, patch.object(access,"create") as create_service):
                plan=access.prepare(policy,planned,{uid:view},args.tool,base="b"*40,head=head,list_items=items)
                fleet.write(path/"gateway-plan.json",plan)
                archived=json.loads((path/"gateway-plan.json").read_bytes())
                clean=fleet.load_state(policy,None,"push",head,"new-engine")
                self.assertNotIn(uid,clean["nodes"])
                create_grant.reset_mock()
                create_service.reset_mock()
                for altered in (dict(row,reason="held"),dict(row,selection="different"),
                                dict(row,witness=dict(row["witness"],proof="other"))):
                    with self.assertRaises(ValueError):
                        run(archived,altered,planned)
                with self.assertRaises(ValueError):
                    run(archived,row,dict(clean,attempts={uid:{"phase":"applying"}}))
                self.assertFalse(any(not c.kwargs["preview"] for c in create_grant.call_args_list))
                self.assertFalse(any(not c.kwargs["preview"] for c in create_service.call_args_list))
                # Stop exactly at the first write. A fresh Fleet process
                # with no cached nodes must get here after live verification.
                def capture(config, *, preview):
                    if not preview:
                        raise StopIteration("first mutation")
                create_grant.side_effect=capture
                with self.assertRaisesRegex(StopIteration,"first mutation"):
                    run(archived,dict(row,witness=dict(row["witness"],at="later")),clean)
