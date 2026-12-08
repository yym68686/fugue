import copy
import json
import io
import unittest
from unittest import mock

from scripts import select_managed_ssh_transport as transport
from scripts.run_managed_ssh_transport import api_origin, await_evidence, validate_operation
from scripts.observe_managed_ssh_front import EvidencePending
from scripts import run_managed_ssh_transport as runner


class SSHTransportSelectionTest(unittest.TestCase):
    def test_batch_validates_all_authorities_before_writing_and_stops_after_failure(self):
        config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
        stage['nodes'].extend([{'id':'worker-b','publicAddress':'1.1.1.1'},{'id':'worker-c','publicAddress':'8.8.4.4'}])
        operation={'schema':'fugue.ssh-transport-operation/v2','stage':'deploy/environments/production/managed-ssh/front-stage.json','selections':['deploy/environments/production/managed-ssh/transport/'+name+'.json' for name in ('first','second','third')],'action':'stage'}
        records={operation['stage']:stage}
        for index,path in enumerate(operation['selections']):
            records[path]=dict(config,node=stage['nodes'][index]['id'],service='ssh-'+str(index),stageDigest=transport.digest(stage))
        with mock.patch.object(runner.Path,'read_bytes',lambda path:json.dumps(records[str(path)]).encode()), mock.patch.object(runner,'api_origin',return_value='https://control.example'), mock.patch.dict(runner.os.environ,{'FUGUE_API_KEY':'fixture-token'}), mock.patch.object(runner.sys,'stderr',io.StringIO()):
            with mock.patch.object(transport,'select',side_effect=[{'phase':'staged','verified':True},ValueError('second node unavailable')]) as select:
                with self.assertRaisesRegex(ValueError,'second node unavailable'):runner.run(operation,'unused-probe')
                self.assertEqual(select.call_count,2)
            records[operation['selections'][2]]['node']='worker-a'
            with mock.patch.object(transport,'select') as select:
                with self.assertRaisesRegex(ValueError,'repeat a node'):runner.run(operation,'unused-probe')
                select.assert_not_called()

    def test_waits_only_for_pending_read_evidence_with_one_bounded_deadline(self):
        clock = [0]
        reads = []
        def read():
            reads.append(clock[0])
            if len(reads)<3:raise EvidencePending('awaiting controller observation')
            return {'verified': True}
        def sleep(seconds):clock[0]+=seconds
        self.assertTrue(await_evidence(read,20,sleep,lambda:clock[0])['verified'])
        self.assertEqual(reads,[0,5,10])
        def foreign():raise ValueError('identity changed')
        with self.assertRaisesRegex(ValueError,'identity changed'):await_evidence(foreign,20,sleep,lambda:clock[0])
        self.assertEqual(clock[0],10)
        def pending():raise EvidencePending('still pending')
        with self.assertRaises(EvidencePending):await_evidence(pending,20,sleep,lambda:clock[0])
        self.assertEqual(clock[0],15)

    def test_host_runner_resolves_only_declared_internal_service_and_port(self):
        stage = {'namespace': 'test-system', 'apiURL': 'http://api.test-system.svc.cluster.local:80'}
        service = {'metadata': {'uid': 'api-service'}, 'spec': {'type': 'ClusterIP', 'clusterIP': '10.2.2.10', 'ports': [{'port': 80}]}}
        def kube(args):
            self.assertEqual(args, ['get', 'service', 'api', '-n', 'test-system', '-o', 'json'])
            return json.dumps(service)
        self.assertEqual(api_origin(stage, kube), 'http://10.2.2.10:80')
        service['spec']['type'] = 'NodePort'
        service['spec']['ports'][0]['nodePort'] = 30080
        self.assertEqual(api_origin(stage, kube), 'http://10.2.2.10:80')
        service['spec']['ports'][0]['port'] = 8080
        with self.assertRaises(ValueError):api_origin(stage, kube)
        stage['apiURL'] = 'https://api.example'
        self.assertEqual(api_origin(stage, kube), 'https://api.example')
        stage['apiURL'] = 'https://api.example?token=secret'
        with self.assertRaises(ValueError):api_origin(stage, kube)

    def test_operation_cannot_escape_reviewed_configuration_or_select_implicit_action(self):
        operation = {'schema': 'fugue.ssh-transport-operation/v1', 'stage': 'deploy/environments/production/managed-ssh/front-stage.json', 'selection': 'deploy/environments/production/managed-ssh/transport/fixture.json', 'action': 'stage'}
        self.assertEqual(validate_operation(operation), operation)
        for field, value in [('stage', '/tmp/stage.json'), ('selection', 'deploy/environments/production/managed-ssh/transport/../fixture.json'), ('action', 'automatic')]:
            candidate = dict(operation)
            candidate[field] = value
            with self.assertRaises(ValueError):validate_operation(candidate)
        batch={key:value for key,value in operation.items() if key!='selection'}
        batch.update(schema='fugue.ssh-transport-operation/v2',selections=[operation['selection']])
        self.assertEqual(validate_operation(batch),batch)
        for selections in [[],[operation['selection']]*2,['/tmp/selection.json']]:
            candidate=dict(batch,selections=selections)
            with self.assertRaises(ValueError):validate_operation(candidate)

    def fixture(self):
        stage = {'namespace': 'test-system', 'nodes': [{'id': 'worker-a', 'publicAddress': '8.8.8.8'}]}
        config = {'schema': 'fugue.ssh-transport-selection/v1', 'namespace': 'test-system', 'node': 'worker-a', 'service': 'ssh-public', 'stageDigest': transport.digest(stage), 'applications': ['app_fixture'], 'stagedGeneration': 1, 'servingGeneration': 2, 'compensationGeneration': 3}
        pod = {'metadata': {'uid': 'pod-a', 'namespace': 'test-system', 'name': 'front-a'}, 'spec': {'nodeName': 'worker-a'}, 'status': {'podIP': '10.1.1.2'}}
        evidence = {'observed_at': 'fixture-time', 'selector': {'slot': 'front-a'}, 'pod': pod, 'route_digest': 'routes-a', 'bindings': [{'public_port': 24000, 'route': {'app_id': 'app_fixture', 'target_host': 'backend'}}]}
        state = {}
        writes = []
        def kube(args, value=None):
            if args[0] == 'get':
                if args[1] == 'service':return json.dumps(state['service']) if 'service' in state else ''
                if args[1] == 'services':return json.dumps({'items': [state['service']]+state.get('foreign', [])})
                if args[1] == 'endpointslices':return json.dumps({'items': [{'metadata': {'ownerReferences': [{'kind': 'Service', 'uid': state['service']['metadata']['uid'], 'controller': True}]}, 'ports': state.get('endpoint_ports',[{key:port[key] for key in ('name','protocol','port')} for port in state['service']['spec']['ports']]), 'endpoints': [{'nodeName': 'worker-a', 'addresses': ['10.1.1.2'], 'targetRef': {'kind': 'Pod', **pod['metadata']}, 'conditions': {'ready': True}}]}]})
                self.fail(args)
            if args[0] == 'create':
                if state.get('service'):raise ValueError('already exists')
                state['service'] = copy.deepcopy(value)
                state['service']['metadata'].update(uid='service-a', resourceVersion='1')
                state['service']['spec']['clusterIP'] = '10.2.2.2'
            elif args[0] == 'patch':
                patch = json.loads(args[args.index('-p')+1])
                candidate = copy.deepcopy(state['service'])
                for operation in patch:
                    keys = operation['path'].strip('/').split('/')
                    parent = candidate
                    for key in keys[:-1]:parent = parent[key]
                    key = keys[-1]
                    if operation['op'] == 'test':
                        if parent[key] != operation['value']:raise ValueError('CAS conflict')
                    elif operation['op'] == 'remove':del parent[key]
                    else:parent[key] = operation['value']
                candidate['metadata']['resourceVersion'] = str(int(candidate['metadata']['resourceVersion'])+1)
                state['service'] = candidate
            else:self.fail('unexpected mutation '+str(args))
            writes.append(copy.deepcopy(state['service']))
            return ''
        observed = []
        def observe(public):
            observed.append(public)
            return copy.deepcopy(evidence)
        witnesses = []
        class Witness:
            def __init__(self):
                self.exchanges = 0
                self.closed = False
            def exchange(self):self.exchanges += 1
            def close(self):self.closed = True
        def witness(address, binding):
            value = Witness()
            witnesses.append(value)
            return value
        return config, stage, evidence, state, writes, kube, observe, witness, witnesses

    def test_initial_selection_and_compensation_preserve_both_witnesses(self):
        config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
        staged = transport.select(config, stage, 'stage', observe, kube=kube)
        self.assertFalse(staged['public_changed'])
        self.assertNotIn('externalIPs', state['service']['spec'])
        self.assertEqual(transport.select(config, stage, 'stage', observe, kube=kube), staged)
        selected = transport.select(config, stage, 'activate', observe, witness, kube, lambda seconds: None)
        self.assertTrue(selected['held_sessions_preserved'])
        self.assertEqual(state['service']['spec']['externalIPs'], ['8.8.8.8'])
        self.assertEqual(state['service']['spec']['clusterIP'], '10.2.2.2')
        restored = transport.select(config, stage, 'compensate', observe, witness, kube, lambda seconds: None)
        self.assertEqual(restored['phase'], 'compensated')
        self.assertNotIn('externalIPs', state['service']['spec'])
        self.assertEqual(state['service']['spec']['selector'], evidence['selector'])
        self.assertTrue(all(value.closed and value.exchanges >= 3 for value in witnesses))
        with self.assertRaises(ValueError):transport.select(config, stage, 'activate', observe, witness, kube)
        self.assertEqual(len(writes), 3)

    def test_reactivation_requires_exact_compensated_predecessor_and_is_idempotent(self):
        config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
        transport.select(config, stage, 'stage', observe, kube=kube)
        transport.select(config, stage, 'activate', observe, witness, kube, lambda seconds: None)
        repeated=transport.select(config, stage, 'activate', observe, witness, kube)
        self.assertTrue(repeated['already_selected'])
        self.assertEqual(len(writes),2)
        transport.select(config, stage, 'compensate', observe, witness, kube, lambda seconds: None)
        repeated=transport.select(config, stage, 'compensate', observe, witness, kube)
        self.assertTrue(repeated['already_selected'])
        previous_digest=transport.digest(config)
        restored=dict(config,schema='fugue.ssh-transport-selection/v2',stagedGeneration=3,servingGeneration=4,compensationGeneration=5,previousServiceUID=state['service']['metadata']['uid'],previousIntentDigest=previous_digest)
        for field,value in [('previousServiceUID','replacement'),('previousIntentDigest','sha256:'+'a'*64)]:
            invalid=dict(restored)
            invalid[field]=value
            with self.assertRaises(ValueError):transport.select(invalid,stage,'activate',observe,witness,kube)
        self.assertEqual(len(writes),3)
        result=transport.select(restored,stage,'activate',observe,witness,kube,lambda seconds:None)
        self.assertTrue(result['verified'])
        self.assertEqual(state['service']['metadata']['annotations'][transport.GENERATION],'4')
        self.assertEqual(state['service']['metadata']['annotations'][transport.INTENT],transport.digest(restored))
        transport.select(restored,stage,'compensate',observe,witness,kube,lambda seconds:None)
        self.assertEqual(state['service']['metadata']['annotations'][transport.GENERATION],'5')
        self.assertEqual(len(writes),5)

    def test_failed_public_verification_compensates_only_its_selection(self):
        config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
        transport.select(config, stage, 'stage', observe, kube=kube)
        def failing(public):
            if state['service']['metadata']['annotations'][transport.PHASE] == 'serving':
                raise ValueError('public path failed')
            return observe(public)
        with self.assertRaisesRegex(ValueError, 'exact selection compensated'):
            transport.select(config, stage, 'activate', failing, witness, kube, lambda seconds: None)
        self.assertEqual(state['service']['metadata']['annotations'][transport.GENERATION], '3')
        self.assertNotIn('externalIPs', state['service']['spec'])
        self.assertTrue(all(value.closed for value in witnesses))

    def test_reobservation_preserves_controller_published_ports_without_writing(self):
        for change in ('valid','orphan','wrong-binding','wrong-target','selector','address','digest','missing-declared','missing-endpoint'):
            with self.subTest(change=change):
                config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
                transport.select(config, stage, 'stage', observe, kube=kube)
                transport.select(config, stage, 'activate', observe, witness, kube, lambda _:None)
                service=state['service']
                service['spec']['ports'].append({'name':'ssh-24001','protocol':'TCP','port':24001,'targetPort':24001})
                binding={'id':'binding-extra','tenant_id':'tenant-extra','app_id':'app-extra','identity_id':'identity-extra','public_port':24001}
                if change=='wrong-binding': binding['public_port']=24002
                service['metadata']['annotations'][transport.BINDINGS]=json.dumps({'24001':binding} if change!='orphan' else {})
                if change=='wrong-target': service['spec']['ports'][-1]['targetPort']=24002
                if change=='selector': service['spec']['selector']={'slot':'another-front'}
                if change=='address': service['spec']['externalIPs']=['1.1.1.1']
                if change=='missing-declared': service['spec']['ports'].pop(0)
                if change=='missing-endpoint': state['endpoint_ports']=[{'name':'ssh-24000','protocol':'TCP','port':24000}]
                service['metadata']['annotations'][transport.SELECTION]=transport.digest(transport.projection(service['spec']))
                if change=='digest': service['metadata']['annotations'][transport.SELECTION]='sha256:'+'0'*64
                before=copy.deepcopy(service)
                if change=='valid':
                    result=transport.select(config,stage,'activate',observe,witness,kube)
                    self.assertTrue(result['already_selected'])
                    self.assertFalse(result['public_changed'])
                else:
                    with self.assertRaises(ValueError): transport.select(config,stage,'activate',observe,witness,kube)
                self.assertEqual(state['service'],before)
                self.assertEqual(len(writes),2)

    def test_serving_evidence_is_restricted_to_validated_read_only_reobservation(self):
        config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
        transport.select(config, stage, 'stage', observe, kube=kube)
        def desired_pending(public):
            raise EvidencePending('desired authorization still projecting')
        serving = mock.Mock(side_effect=observe)
        with self.assertRaises(EvidencePending):
            transport.select(config, stage, 'activate', desired_pending, witness, kube, observe_serving=serving)
        serving.assert_not_called()
        self.assertEqual(len(writes), 1)
        transport.select(config, stage, 'activate', observe, witness, kube, lambda _:None)
        result = transport.select(config, stage, 'activate', desired_pending, witness, kube, observe_serving=serving)
        self.assertTrue(result['already_selected'])
        self.assertFalse(result['public_changed'])
        self.assertEqual(serving.call_args_list, [mock.call(False), mock.call(True)])
        self.assertEqual(len(writes), 2)
        # Matching generation alone cannot bypass ownership/selection checks.
        for field, value in ((transport.INTENT, 'foreign-intent'), (transport.PHASE, 'staged'), (transport.SELECTION, 'foreign-selection')):
            before = copy.deepcopy(state['service'])
            state['service']['metadata']['annotations'][field] = value
            with self.assertRaises(ValueError):
                transport.select(config, stage, 'activate', desired_pending, witness, kube, observe_serving=serving)
            state['service'] = before
        with self.assertRaises(EvidencePending):
            transport.select(config, stage, 'compensate', desired_pending, witness, kube, observe_serving=serving)
        self.assertEqual(len(writes), 2)

    def test_newer_or_foreign_selection_cannot_be_overwritten_by_compensation(self):
        config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
        transport.select(config, stage, 'stage', observe, kube=kube)
        def superseded(public):
            if state['service']['metadata']['annotations'][transport.PHASE] == 'serving':
                state['service']['metadata']['annotations'][transport.GENERATION] = '4'
                state['service']['metadata']['resourceVersion'] = '4'
                raise ValueError('superseded')
            return observe(public)
        with self.assertRaises(ValueError):transport.select(config, stage, 'activate', superseded, witness, kube)
        self.assertEqual(len(writes), 2)
        self.assertEqual(state['service']['metadata']['annotations'][transport.GENERATION], '4')
        self.assertEqual(state['service']['spec']['externalIPs'], ['8.8.8.8'])

    def test_capture_missing_witness_and_foreign_service_fail_before_public_write(self):
        for change in ('capture', 'no-witness', 'foreign-owner', 'drift'):
            with self.subTest(change=change):
                config, stage, evidence, state, writes, kube, observe, witness, witnesses = self.fixture()
                transport.select(config, stage, 'stage', observe, kube=kube)
                if change == 'capture':state['foreign'] = [{'metadata': {'uid': 'another-service'}, 'spec': {'externalIPs': ['8.8.8.8'], 'ports': [{'port': 24000}]}}]
                if change == 'no-witness':witness = None
                if change == 'foreign-owner':state['service']['metadata']['labels']['app.kubernetes.io/managed-by'] = 'another-manager'
                if change == 'drift':state['service']['spec']['selector'] = {'slot': 'unexpected'}
                with self.assertRaises(ValueError):transport.select(config, stage, 'activate', observe, witness, kube)
                self.assertEqual(len(writes), 1)


    def test_serving_handoff_replaces_selector_preserves_bindings_and_rolls_back_on_failure(self):
        stage = {'namespace': 'test-system', 'nodes': [{'id': 'worker-a', 'publicAddress': '8.8.8.8'}]}
        old_slot = 'ssh-front-old000000000000000000000'
        new_slot = 'ssh-front-new000000000000000000000'
        old_pod = {'metadata': {'uid': 'pod-old', 'namespace': 'test-system', 'name': 'front-old'}, 'spec': {'nodeName': 'worker-a'}, 'status': {'podIP': '10.1.1.1'}}
        new_pod = {'metadata': {'uid': 'pod-new', 'namespace': 'test-system', 'name': 'front-new'}, 'spec': {'nodeName': 'worker-a'}, 'status': {'podIP': '10.1.1.2'}}
        evidence = {'observed_at': 'fixture-time', 'selector': {'fugue.pro/ssh-front-slot': new_slot}, 'pod': new_pod, 'route_digest': 'routes-new', 'bindings': [{'public_port': 24000, 'route': {'app_id': 'app_fixture', 'target_host': 'backend'}}]}
        previous_intent = 'sha256:' + '1' * 64
        bindings_json = json.dumps({'24000': {'id': 'b1', 'tenant_id': 't1', 'app_id': 'app_fixture', 'identity_id': 'id1', 'public_port': 24000}})
        initial_spec = {'type': 'ClusterIP', 'clusterIP': '10.2.2.2', 'selector': {'fugue.pro/ssh-front-slot': old_slot}, 'ports': [{'name': 'ssh-24000', 'protocol': 'TCP', 'port': 24000, 'targetPort': 24000}], 'publishNotReadyAddresses': False, 'internalTrafficPolicy': 'Local', 'externalIPs': ['8.8.8.8'], 'externalTrafficPolicy': 'Local'}
        config = {'schema': 'fugue.ssh-transport-selection/v3', 'namespace': 'test-system', 'node': 'worker-a', 'service': 'ssh-public', 'stageDigest': transport.digest(stage), 'applications': ['app_fixture'], 'previousServiceUID': 'service-a', 'previousIntentDigest': previous_intent, 'previousSlot': old_slot, 'stagedGeneration': 4, 'servingGeneration': 5, 'compensationGeneration': 6}
        def make_state():
            return {'service': {'metadata': {'name': 'ssh-public', 'namespace': 'test-system', 'uid': 'service-a', 'resourceVersion': '10', 'labels': {'app.kubernetes.io/managed-by': transport.MANAGER}, 'annotations': {transport.GENERATION: '4', transport.INTENT: previous_intent, transport.PHASE: 'serving', transport.SELECTION: transport.digest(transport.projection(initial_spec)), transport.BINDINGS: bindings_json}}, 'spec': copy.deepcopy(initial_spec)}}

        state = make_state()
        writes = []
        def kube(args, value=None):
            if args[0] == 'get':
                if args[1] == 'service': return json.dumps(state['service'])
                if args[1] == 'services': return json.dumps({'items': [state['service']]})
                if args[1] == 'pods': return json.dumps({'items': [old_pod]})
                if args[1] == 'endpointslices':
                    active_pod = new_pod if state['service']['spec']['selector']['fugue.pro/ssh-front-slot'] == new_slot else old_pod
                    return json.dumps({'items': [{'metadata': {'ownerReferences': [{'kind': 'Service', 'uid': 'service-a', 'controller': True}]}, 'ports': [{'name': 'ssh-24000', 'protocol': 'TCP', 'port': 24000}], 'endpoints': [{'nodeName': 'worker-a', 'addresses': [active_pod['status']['podIP']], 'targetRef': {'kind': 'Pod', **active_pod['metadata']}, 'conditions': {'ready': True}}]}]})
                self.fail(args)
            if args[0] == 'patch':
                patch = json.loads(args[args.index('-p')+1])
                candidate = copy.deepcopy(state['service'])
                for op in patch:
                    keys = op['path'].strip('/').split('/')
                    parent = candidate
                    for key in keys[:-1]: parent = parent[key]
                    key = keys[-1]
                    if op['op'] == 'test':
                        if parent[key] != op['value']: raise ValueError('CAS conflict')
                    elif op['op'] == 'remove': del parent[key]
                    else: parent[key] = op['value']
                candidate['metadata']['resourceVersion'] = str(int(candidate['metadata']['resourceVersion'])+1)
                state['service'] = candidate
                writes.append(copy.deepcopy(candidate))
                return ''
            self.fail(args)

        witnesses = []
        class Witness:
            def __init__(self): self.exchanges = 0; self.closed = False
            def exchange(self): self.exchanges += 1
            def close(self): self.closed = True
        def witness(address, binding):
            w = Witness(); witnesses.append(w); return w

        result = transport.select(config, stage, 'activate', lambda public: copy.deepcopy(evidence), witness, kube, lambda _: None)
        self.assertTrue(result['verified'])
        self.assertTrue(result['public_changed'])
        self.assertEqual(state['service']['spec']['selector'], {'fugue.pro/ssh-front-slot': new_slot})
        self.assertEqual(state['service']['spec']['externalIPs'], ['8.8.8.8'])
        self.assertEqual(state['service']['metadata']['annotations'][transport.GENERATION], '5')
        self.assertEqual(state['service']['metadata']['annotations'][transport.BINDINGS], bindings_json)
        # Re-run is idempotent.
        again = transport.select(config, stage, 'activate', lambda public: copy.deepcopy(evidence), witness, kube, lambda _: None)
        self.assertTrue(again['already_selected'])
        self.assertFalse(again['public_changed'])
        self.assertEqual(len(writes), 1)

        # Rollback on post-patch observation failure restores previous selector with serving phase.
        state = make_state()
        writes.clear()
        def fail_after_patch(public):
            if state['service']['spec']['selector']['fugue.pro/ssh-front-slot'] == new_slot:
                raise ValueError('post-handoff probe failed')
            return copy.deepcopy(evidence)
        with self.assertRaisesRegex(ValueError, 'exact selection compensated'):
            transport.select(config, stage, 'activate', fail_after_patch, witness, kube, lambda _: None)
        self.assertEqual(state['service']['spec']['selector'], {'fugue.pro/ssh-front-slot': old_slot})
        self.assertEqual(state['service']['spec']['externalIPs'], ['8.8.8.8'])
        self.assertEqual(state['service']['metadata']['annotations'][transport.PHASE], 'serving')
        self.assertEqual(state['service']['metadata']['annotations'][transport.GENERATION], '6')
        self.assertEqual(state['service']['metadata']['annotations'][transport.BINDINGS], bindings_json)

if __name__ == '__main__':
    unittest.main()
