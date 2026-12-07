import copy
import unittest

from scripts import observe_managed_ssh_serving_handoff as handoff
from scripts import select_managed_ssh_transport as transport
from scripts.reconcile_agent_edge_trust import canonical


class HandoffObservationTest(unittest.TestCase):
    def setUp(self):
        selector = {handoff.SLOT: 'old-slot'}
        self.edge = {'namespace': 'system', 'edge_id': 'edge-a', 'public_service': 'ssh',
                     'service_uid': 'service-a', 'pod_labels': selector, 'public_address': '8.8.8.8',
                     'image': 'registry.example/front@sha256:'+'a'*64,
                     'binding_publication': {'intent_digest': 'sha256:'+'c'*64}}
        self.spec = {'type': 'ClusterIP', 'selector': selector, 'externalIPs': ['8.8.8.8'],
                     'externalTrafficPolicy': 'Local', 'internalTrafficPolicy': 'Local',
                     'ports': [{'name': 'ssh-22001', 'port': 22001, 'targetPort': 22001, 'protocol': 'TCP'}]}
        self.binding = {'id': 'binding-a', 'tenant_id': 'tenant-a', 'app_id': 'app_fixture',
                        'identity_id': 'identity-a', 'public_port': 22001}
        self.service = {'metadata': {'name': 'ssh', 'namespace': 'system', 'uid': 'service-a', 'resourceVersion': '20',
                                     'labels': {'app.kubernetes.io/managed-by': transport.MANAGER},
                                     'annotations': {transport.GENERATION: '4', transport.PHASE: 'serving',
                                                     transport.INTENT: self.edge['binding_publication']['intent_digest'],
                                                     transport.SELECTION: transport.digest(transport.projection(self.spec)),
                                                     transport.BINDINGS: canonical({'22001': self.binding})}},
                        'spec': self.spec}
        self.old_pod = {'metadata': {'uid': 'pod-a', 'name': 'old-pod', 'namespace': 'system'},
                        'spec': {'nodeName': 'edge-a'}, 'status': {'podIP': '10.2.0.2',
                        'containerStatuses': [{'imageID': self.edge['image'], 'ready': True}]}}
        self.candidate = {'bindings': [dict(self.binding, binding_id='binding-a')],
                          'selector': {handoff.SLOT: 'new-slot'}, 'image': 'registry.example/front@sha256:'+'b'*64,
                          'pod': {'metadata': {'uid': 'pod-b'}}, 'route_digest': 'sha256:'+'d'*64}
        self.endpoint = {'nodeName': 'edge-a', 'addresses': ['10.2.0.2'],
                         'targetRef': dict(self.old_pod['metadata'], kind='Pod'),
                         'conditions': {'ready': True}}
        self.reads = []

    def kube(self, args):
        self.assertEqual(args[0], 'get')
        kind = args[1]
        self.reads.append(kind)
        if kind == 'service':
            return canonical(self.service)
        if kind == 'pods':
            return canonical({'items': [self.old_pod]})
        if kind == 'endpointslices':
            return canonical({'items': [{'metadata': {'ownerReferences': [{'kind': 'Service', 'controller': True, 'uid': 'service-a'}]},
                                        'endpoints': [self.endpoint], 'ports': [{'name': 'ssh-22001', 'port': 22001, 'protocol': 'TCP'}]}]})
        self.fail(args)

    def observe_candidate(self, stage, node, apps, api, probe, **kwargs):
        self.assertEqual(node, self.edge['edge_id'])
        self.assertEqual(apps, ['app_fixture'])
        self.assertIs(kwargs['public'], True)
        return self.candidate

    def test_observes_predecessor_and_every_port_without_a_write(self):
        result = handoff.observe({}, self.edge, None, None, self.kube, self.observe_candidate)
        self.assertTrue(result['verified'])
        self.assertEqual(result['ports'], [22001])
        self.assertEqual(result['serving_pod_uid'], 'pod-a')
        self.assertEqual(result['candidate_pod_uid'], 'pod-b')
        self.assertEqual(self.reads, ['service', 'pods', 'endpointslices', 'service', 'endpointslices'])

    def test_rejects_same_or_replaced_predecessor_and_changed_binding(self):
        def observe(candidate):
            return handoff.observe({}, self.edge, None, None, self.kube, candidate)
        with self.assertRaisesRegex(ValueError, 'must be different'):
            observe(lambda *args, **kwargs: dict(self.candidate, selector=self.edge['pod_labels']))
        with self.assertRaisesRegex(ValueError, 'ownership differs'):
            observe(lambda *args, **kwargs: dict(self.candidate, bindings=[dict(self.binding, binding_id='wrong')]))
        def changed(*args, **kwargs):
            self.service['metadata']['resourceVersion'] = '21'
            return self.candidate
        with self.assertRaisesRegex(ValueError, 'changed during observation'):
            observe(changed)

    def test_fails_closed_for_service_or_mapping_drift(self):
        for change in ('uid', 'phase', 'address', 'port', 'binding'):
            with self.subTest(change=change):
                service = copy.deepcopy(self.service)
                if change == 'uid':
                    service['metadata']['uid'] = 'other'
                elif change == 'phase':
                    service['metadata']['annotations'][transport.PHASE] = 'compensated'
                elif change == 'address':
                    service['spec']['externalIPs'] = ['1.1.1.1']
                elif change == 'port':
                    service['spec']['ports'][0]['targetPort'] = 22002
                else:
                    service['metadata']['annotations'][transport.BINDINGS] = '{}'
                service['metadata']['annotations'][transport.SELECTION] = transport.digest(transport.projection(service['spec']))
                with self.assertRaises(ValueError):
                    handoff.inventory(service, self.edge)


if __name__ == '__main__':
    unittest.main()
