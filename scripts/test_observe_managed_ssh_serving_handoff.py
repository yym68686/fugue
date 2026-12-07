import copy
import datetime
import subprocess
import unittest
from unittest.mock import patch

from scripts import observe_managed_ssh_front as front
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

    def test_separates_public_and_candidate_probe_without_report_of_raw_output(self):
        target = '192.0.2.1:22001'
        binding = {'public_key': 'key', 'fingerprint': 'fingerprint'}
        with patch.object(front.subprocess, 'run') as run:
            for path, reported, expected in (
                ('candidate', 'target_unreachable', 'target_unreachable'),
                ('serving public', 'handshake_failed', 'handshake_failed'),
                ('serving public', 'identity_mismatch', 'identity_mismatch'),
                ('candidate', 'private diagnostic contents', 'probe_failed'),
            ):
                with self.subTest(path=path, reported=reported):
                    run.return_value = subprocess.CompletedProcess([], 1, canonical({'reason': reported}), 'private stderr')
                    probe = lambda address, identity: front.probe_identity('probe', address, identity)
                    with self.assertRaisesRegex(ValueError, f'^{path} port 22001: .*: {expected}$'):
                        front.probe_path(probe, target, binding, path, 22001)
            run.side_effect = subprocess.TimeoutExpired('probe', 8)
            with self.assertRaisesRegex(front.ProbeFailure, 'probe_timeout'):
                front.probe_identity('probe', target, binding)

    def test_fresh_but_pending_identity_is_diagnostic_not_traffic_authority(self):
        issued = front.now()
        until = (issued + datetime.timedelta(minutes=2)).isoformat()
        active = {'id': 'slot', 'namespace': 'fixture', 'valid_until': until,
                  'serving': True, 'verified': False, 'convergence_state': 'pending_apply',
                  'loaded_artifact_digest': 'digest', 'pending_apply': {'deadline': until},
                  'evidence': {'fingerprint': 'fingerprint', 'identity_id': 'key', 'artifact_digest': 'digest',
                               'expires_at': until, 'runtime_verified': True, 'key_exchange_verified': True}}
        status = {'intent': {'app_id': 'app_fixture', 'tenant_id': 'tenant',
                             'spec': {'enabled': True, 'identity_id': 'key'}},
                  'binding': {'app_id': 'app_fixture', 'tenant_id': 'tenant', 'identity_id': 'key',
                              'public_port': 22001, 'id': 'binding'},
                  'control': {'identity_id': 'key', 'route_generation': 1, 'active': active}}
        identity = {'app_id': 'app_fixture', 'tenant_id': 'tenant', 'id': 'key',
                    'fingerprint': 'fingerprint', 'public_key': 'key text'}
        ack = {'routes': [{'public_port': 22001, 'app_id': 'app_fixture', 'tenant_id': 'tenant',
                           'target_host': 'slot.fixture.svc.cluster.local', 'target_port': 2222, 'status': 'ready'}]}
        with self.assertRaisesRegex(front.EvidencePending, r'state=pending_apply, serving=true, evidence=fresh_unverified'):
            front.selected_binding('app_fixture', status, identity, ack, {'group': 'group'})
        active['evidence']['expires_at'] = issued.isoformat()
        with self.assertRaisesRegex(front.EvidencePending, r'evidence=stale'):
            front.selected_binding('app_fixture', status, identity, ack, {'group': 'group'}, allow_serving=True)


if __name__ == '__main__':
    unittest.main()
