import copy
import unittest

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
        uid = self.key["nodeUID"]
        state = {"nodes":{uid:{"reason":"verified"}}, "attempts":{}}
        access.eligible(state, uid)
        state["attempts"][uid] = {"phase":"verified"}
        access.eligible(state, uid)
        for phase in ("applying", "blocked", "external_pending", "prepare_blocked"):
            state["attempts"][uid]["phase"] = phase
            with self.assertRaisesRegex(ValueError,"convergence"):
                access.eligible(state, uid)
        state["attempts"][uid]["phase"] = "verified"
        state["nodes"][uid]["reason"] = "observation_failed"
        with self.assertRaisesRegex(ValueError,"convergence"):
            access.eligible(state, uid)
