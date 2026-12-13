import json
from pathlib import Path
import tempfile
import unittest

from scripts import retire_edge_workloads as mod


def sample_config():
    return {'schema': 'fugue.edge-workload-retire/v1', 'generation': 1, 'namespace': 'system',
            'protectedServices': ['primary'], 'workloads': [
                {'kind': 'DaemonSet', 'name': 'standby', 'reason': 'idle slot'},
                {'kind': 'Deployment', 'name': 'candidate', 'reason': 'withdrawn slot'}]}


def owner(kind, name, uid):
    return [{'controller': True, 'kind': kind, 'name': name, 'uid': uid}]


class Cluster:
    def __init__(self):
        self.resources = {
            'services': [{'metadata': {'name': 'primary'}, 'spec': {'selector': {'slot': 'active'}}}],
            'nodes': [{'metadata': {'name': 'node-a'}, 'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}],
            'replicasets': [{'metadata': {'uid': 'rs-id', 'ownerReferences': owner('Deployment', 'candidate', 'candidate-id')}}],
            'pods': [], 'endpointslices': []}
        self.writes = []
        self.workloads = {}
        for w in sample_config()['workloads']:
            kind, name = w['kind'], w['name']
            self.workloads[name] = {'kind': kind, 'metadata': {'namespace': 'system', 'name': name,
                'uid': name + '-id', 'resourceVersion': '10', 'generation': 3},
                'spec': {'template': {'metadata': {'labels': {'slot': name}}, 'spec': {}}},
                'status': {'observedGeneration': 3}}
        self.workloads['candidate']['spec']['replicas'] = 1

    def add_pod(self, daemon=False):
        refs = owner('DaemonSet', 'standby', 'standby-id') if daemon else owner('ReplicaSet', 'candidate-previous', 'rs-id')
        self.resources['pods'].append({'metadata': {'name': 'old', 'uid': 'pod-id', 'labels': {'slot': 'old'},
              'ownerReferences': refs}, 'spec': {'nodeName': 'node-a'}, 'status': {'podIP': '192.0.2.5'}})

    def kube(self, *args):
        if args[:2] == ('-n', 'system'):
            args = args[2:]
        action, kind, name = args[:3]
        if kind in self.resources:
            scope = {'nodes': (), 'endpointslices': ('-A',)}.get(kind, ('-n', 'system'))
            assert args == ('get', kind, '-o', 'json', *scope)
            return json.dumps({'items': self.resources[kind]})
        obj = self.workloads[name]
        if action == 'get':
            return json.dumps(obj)
        assert action == 'patch' and args[3] == '--type=json'
        uid, version, update = json.loads(args[-1])
        for test in (uid, version):
            assert test['op'] == 'test' and test['value'] == obj['metadata'][test['path'].split('/')[-1]]
        self.writes.append(name)
        if kind == 'deployment':
            obj['spec']['replicas'] = update['value']
        else:
            obj['spec']['template']['spec']['nodeSelector'] = update['value']
        obj['metadata']['resourceVersion'] = '11'
        obj['metadata']['generation'] = obj['status']['observedGeneration'] = 4
        return '{}'

    def preview(self):
        return mod.reconcile(sample_config(), '', kube=self.kube)

    def apply(self, plan=None, path=''):
        return mod.reconcile(sample_config(), path, True, self.kube, lambda _: None, self.preview() if plan is None else plan)


class RetirementTests(unittest.TestCase):
    def test_unknown_execution_or_protected_service_stops_confirmation_without_waiting(self):
        for unknown in (True, False):
            c = Cluster()
            c.apply()
            c.add_pod()
            if unknown:
                c.resources['nodes'][0]['status']['conditions'][0]['status'] = 'Unknown'
            else:
                c.resources['services'][0]['spec']['selector'] = {'slot': 'candidate'}
            obj = c.workloads['candidate']
            waits = []
            with self.subTest(unknown=unknown), self.assertRaisesRegex(RuntimeError, 'unconfirmed'):
                mod.confirm_retirement(c.kube, sample_config(), sample_config()['workloads'][1],
                                       mod.identity(obj), waits.append)
            self.assertEqual(waits, [])

    def test_identity_guarded_and_idempotent(self):
        c = Cluster()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'report.json'
            result = c.apply(path=path)
            self.assertEqual(result, json.loads(path.read_text()))
            self.assertTrue(all(w['verified'] for w in result['workloads']))
            self.assertTrue(all(w['action'] == 'noop' for w in c.apply()['workloads']))
            self.assertEqual(c.writes, ['standby', 'candidate'])

    def test_checks_every_target_before_first_write(self):
        c = Cluster()
        c.resources['services'][0]['spec']['selector'] = {'slot': 'candidate'}
        with self.assertRaisesRegex(RuntimeError, 'protected service primary'):
            c.apply()
        self.assertEqual(c.writes, [])

    def test_zero_desired_does_not_hide_old_pods(self):
        for daemon in (True, False):
            c = Cluster()
            c.apply()
            c.add_pod(daemon)
            c.resources['pods'][0]['metadata']['deletionTimestamp'] = '2026-01-01T00:00:00Z'
            c.resources['nodes'][0]['status']['conditions'][0]['status'] = 'Unknown'
            report = c.preview()['workloads'][0 if daemon else 1]
            self.assertFalse(report['verified'])
            self.assertIn('terminating Pod remains', report['blockers'])
            with self.assertRaisesRegex(RuntimeError, 'unreachable node'):
                c.apply()
            self.assertEqual(len(c.writes), 2)

    def test_empty_slice_is_distinct_from_unreadable_inventory(self):
        c = Cluster()
        item = {'metadata': {'name': 'empty'}, 'endpoints': None}
        c.resources['endpointslices'].append(item)
        self.assertTrue(all(w['action'] == 'would_retire' for w in c.preview()['workloads']))
        item['endpoints'] = {}
        with self.assertRaisesRegex(RuntimeError, 'invalid EndpointSlice'):
            c.apply()
        self.assertEqual(c.writes, [])

    def test_endpoint_uid_or_address_blocks_even_if_not_ready(self):
        for endpoint in [{'addresses': [], 'targetRef': {'uid': 'pod-id'}}, {'addresses': ['192.0.2.5']}]:
            c = Cluster()
            c.add_pod()
            c.resources['endpointslices'].append({'metadata': {'name': 'slice'}, 'endpoints': [dict(endpoint, conditions={'ready': False})]})
            with self.assertRaisesRegex(RuntimeError, 'EndpointSlice'):
                c.apply()
            self.assertEqual(c.writes, [])

    def test_plan_does_not_transfer_across_replacement_or_revision(self):
        for key in ('uid', 'resourceVersion'):
            c = Cluster()
            plan = c.preview()
            c.workloads['candidate']['metadata'][key] = 'changed'
            with self.assertRaisesRegex(RuntimeError, 'differs from'):
                c.apply(plan)
            self.assertEqual(c.writes, [])

    def test_stale_controller_and_incomplete_inventory_block_noop(self):
        c = Cluster()
        c.apply()
        c.workloads['standby']['status']['currentNumberScheduled'] = 1
        with self.assertRaisesRegex(RuntimeError, 'controller'):
            c.apply()
        c.resources['nodes'] = []
        with self.assertRaisesRegex(RuntimeError, 'selector'):
            c.apply()

    def test_legacy_retirement_cannot_bypass_live_handoff(self):
        c = Cluster()
        c.add_pod()
        with self.assertRaisesRegex(RuntimeError, 'verified traffic'):
            c.apply()
        self.assertEqual(c.writes, [])
        c.resources['pods'].clear()
        c.apply()
        self.assertEqual(c.writes, ['standby', 'candidate'])

    def test_subscription_outside_protected_list_and_transport_retention(self):
        c = Cluster()
        c.resources['services'].append({'metadata': {'name': 'stream'}, 'spec': {'selector': {'slot': 'candidate'}}})
        c.resources['pods'].append({'metadata': {'uid': 'peer'}, 'spec': {'containers': [{'env': [
            {'name': 'FUGUE_EDGE_ROUTE_BUNDLE_URL', 'value': 'https://stream.system.svc:8443/bundle'},
            {'name': 'FUGUE_EDGE_FRONT_WORKER_TRANSPORT', 'value': json.dumps({'group': 'example', 'node': 'node-a', 'retained': [
                {'slot': 'a', 'source': 'b' * 40, 'image': 'sha256:' + 'a' * 64}]})}]}]}})
        meta = c.workloads['candidate']['spec']['template']['metadata']
        meta['labels'].update({'fugue.io/edge-node': 'node-a', 'fugue.io/edge-group-id': 'example', 'fugue.io/edge-slot': 'a'})
        meta['annotations'] = {'fugue.pro/source-commit': 'b' * 40}
        c.workloads['candidate']['spec']['template']['spec']['containers'] = [
            {'name': 'edge', 'image': 'registry.invalid/test@sha256:' + 'a' * 64,
             'env': [{'name': 'FUGUE_PLATFORM_ARTIFACT_SCOPE', 'value': 'authority-cell:cell-test'}]}]
        reasons = c.preview()['workloads'][1]['blockers']
        for key in ('selected by service', 'Worker subscription', 'retained in Front', 'signed full'):
            self.assertTrue(any(key in reason for reason in reasons), reasons)
        with self.assertRaises(RuntimeError):
            c.apply()
        self.assertEqual(c.writes, [])
        meta['labels']['fugue.io/edge-node'] = 'other-node'
        self.assertNotIn('retained in Front', str(c.preview()['workloads'][1]['blockers']))
        del meta['labels']['fugue.io/edge-node']
        self.assertIn('ambiguous retained', str(c.preview()['workloads'][1]['blockers']))

    def test_front_retained_connections_or_unreadable_inventory_block(self):
        for response in ({'active': [{}], 'count': 1}, {'active': [], 'count': False}, None):
            c = Cluster()
            c.add_pod()
            pod = c.resources['pods'][0]
            pod['metadata']['namespace'] = 'system'
            pod['spec']['containers'] = [{'name': 'edge-front'}]

            def read(*args):
                if args[:2] == ('get', '--raw'):
                    if response is None:
                        raise RuntimeError('unreachable')
                    return json.dumps(response)
                return c.kube(*args)

            report = mod.reconcile(sample_config(), '', kube=read)
            self.assertIn('Front', str(report['workloads'][1]['blockers']))
            self.assertEqual(c.writes, [])

    def test_production_declaration_valid(self):
        mod.validate(mod.strict_json(Path('deploy/environments/production/edge-workload-retire/config.json').read_text()))


if __name__ == '__main__':
    unittest.main()
