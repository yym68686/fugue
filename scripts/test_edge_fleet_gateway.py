import copy
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import edge_fleet_gateway as gateway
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
