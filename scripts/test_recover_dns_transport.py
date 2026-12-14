import base64
import copy
import json
import os
import subprocess
import unittest
from unittest.mock import patch

from scripts import recover_dns_transport as recovery
from scripts import reconcile_dns_transport as transport
from scripts import test_reconcile_dns_transport as fixtures


class RecoveryTests(unittest.TestCase):
    def test_ordinary_handoff_recaptures_and_verifies_independent_forward_pair(self):
        pod = {'metadata': {'name':'receiver','uid':'id','resourceVersion':'8'}, 'status': {'phase':'Running','conditions':[{'type':'Ready','status':'True'}]}}
        old = {'artifact_kind':'dns_answer_bundle', 'scope_key':'global', 'release_channel':'full', 'artifact_release_id':'old', 'fencing_token':40, 'generation_sequence':9}
        new = dict(old, artifact_release_id='new', fencing_token=41, generation_sequence=10)
        base = {'schema':'checkpoint', 'node_id':'node', 'group_id':'group', 'key_id':'key'}
        for scenario in ('success', 'strict', 'older_fence', 'older_sequence', 'foreign_scope', 'changed_pod', 'changed_node', 'different_checkpoint', 'forged_checkpoint'):
            with self.subTest(scenario=scenario):
                before = {'checkpoint':dict(base, applied_at='2026-12-03T11:00:00Z', signature='before', candidate={'assignment':old}), 'snapshot':{'assignment':new, 'parent_digest':'new-parent', 'node_id':'node', 'edge_group_id':'group', 'facts':['read-1']}}
                after = {'checkpoint':dict(base, applied_at='2026-12-03T11:05:00Z', signature='after', candidate={'assignment':dict(new)}), 'snapshot':dict(before['snapshot'], facts=['read-2'])}
                if scenario == 'older_fence':
                    after['snapshot']['assignment'] = dict(new, fencing_token=39)
                if scenario == 'older_sequence':
                    after['snapshot']['assignment'] = dict(new, artifact_release_id='older', fencing_token=42, generation_sequence=8)
                if scenario == 'foreign_scope':
                    before['snapshot']['assignment'] = dict(new, scope_key='elsewhere')
                if scenario == 'changed_node':
                    before['snapshot']['node_id'] = 'other'
                if scenario == 'different_checkpoint':
                    after['checkpoint']['applied_at'] = '2026-12-03T10:59:00Z'
                pods = [pod, copy.deepcopy(pod)]
                if scenario == 'changed_pod':
                    pods[-1]['metadata']['resourceVersion'] = '9'
                mismatch = recovery.DNSObservationRejected('authority_mismatch')
                final_error = recovery.DNSObservationRejected('artifact_authentication') if scenario == 'forged_checkpoint' else None
                with patch.object(recovery,'candidate_request',side_effect=[before,after]), \
                     patch.object(recovery,'verify_observation_input',side_effect=[mismatch,final_error]) as verify, \
                     patch.object(transport,'read_json',side_effect=pods),patch.object(recovery.time,'sleep'):
                    def verify_backend():
                        recovery.verify_candidate({'pod':pod},{'namespace':'dns'},'/protected/verify', ordinary_handoff=scenario != 'strict')
                    if scenario == 'success':
                        verify_backend()
                    else:
                        with self.assertRaises(recovery.DNSObservationRejected):
                            verify_backend()
                    self.assertEqual(verify.call_count, 2 if scenario in ('success','changed_pod','forged_checkpoint') else 1)
                    if verify.call_count == 2:
                        self.assertIs(verify.call_args.args[0],after)

    def test_ordinary_handoff_compares_signed_release_times_across_independent_lanes(self):
        pod = {'metadata': {'name': 'server', 'uid': 'id', 'resourceVersion': '8'},
               'status': {'phase': 'Running', 'conditions': [{'type': 'Ready', 'status': 'True'}]}}
        old = {'artifact_kind': 'dns_answer_bundle', 'scope_key': 'global', 'release_channel': 'full',
               'artifact_release_id': 'full', 'fencing_token': 40, 'generation_sequence': 9}
        new = dict(old, release_channel='gray', artifact_release_id='gray', fencing_token=3, generation_sequence=10)
        def checkpoint(assignment, released, applied):
            return {'node_id': 'node', 'group_id': 'region', 'applied_at': applied,
                    'candidate': {'assignment': assignment, 'release': {'released_at': released}}}
        live = {'node_id': 'node', 'edge_group_id': 'region', 'assignment': new}
        before = {'snapshot': live, 'checkpoint': checkpoint(old, '2026-01-01T00:00:10Z', '2026-01-01T00:00:15Z')}
        self.assertFalse(recovery.ordinary_assignment_at_least(old, dict(new, generation_sequence=9)))
        self.assertFalse(recovery.ordinary_assignment_at_least(old, dict(new, release_channel='full')))
        self.assertFalse(recovery.ordinary_assignment_at_least(old, dict(new, fencing_token=0)))
        for released, valid in [('2026-01-01T00:00:20Z', True), ('2026-01-01T00:00:10Z', False),
                                ('2026-01-01T00:00:05Z', False), (None, False)]:
            after = {'snapshot': dict(live), 'checkpoint': checkpoint(new, released, '2026-01-01T00:00:30Z')}
            mismatch = recovery.DNSObservationRejected('authority_mismatch')
            with self.subTest(released=released), \
                 patch.object(recovery, 'candidate_request', side_effect=[before, after]), \
                 patch.object(recovery, 'verify_observation_input', side_effect=[mismatch, None]) as verify, \
                 patch.object(transport, 'read_json', return_value=pod), patch.object(recovery.time, 'sleep'):
                if valid:
                    recovery.verify_candidate({'pod': pod}, {'namespace': 'dns'}, '/verify', ordinary_handoff=True)
                    self.assertEqual(verify.call_count, 2)
                    self.assertIs(verify.call_args.args[0], after)
                else:
                    with self.assertRaises(recovery.DNSObservationRejected):
                        recovery.verify_candidate({'pod': pod}, {'namespace': 'dns'}, '/verify', ordinary_handoff=True)
                    self.assertEqual(verify.call_count, 1)

    def test_ordinary_pair_detection_preserves_lane_fence_and_original_deadline(self):
        old = {'artifact_kind':'dns_answer_bundle','scope_key':'global','release_channel':'gray', 'artifact_release_id':'gray','release_set_id':'parent','fencing_token':40,'generation_sequence':9}
        self.assertTrue(recovery.ordinary_assignment_at_least(old, dict(old, release_channel='full', artifact_release_id='full', fencing_token=41)))
        self.assertFalse(recovery.ordinary_assignment_at_least(old, dict(old, release_channel='full', release_set_id='foreigner', artifact_release_id='full', fencing_token=41)))
        request = {'checkpoint':{'node_id':'node','group_id':'group','applied_at':'2026-01-01T00:00:00Z', 'parent':{'content_hash':'parent'},'candidate':{'assignment':old, 'artifact':{'content':{'policy':{'max_stale_seconds':60}}}}}, 'snapshot':{'node_id':'node','edge_group_id':'group','parent_digest':'parent','assignment':old, 'checkpoint_valid_until':'2026-01-01T00:01:01Z'}}
        self.assertTrue(recovery.ordinary_pair_in_transition(request))
        request['snapshot']['checkpoint_valid_until'] = '2026-01-01T00:01:00Z'
        self.assertFalse(recovery.ordinary_pair_in_transition(request))
        request['snapshot'].update(checkpoint_valid_until='2026-01-01T00:01:01Z', route_sources={'unknown':'unexpected'})
        self.assertFalse(recovery.ordinary_pair_in_transition(request))

    def test_only_same_publication_forward_renewal_can_repeat_complete_serving_verification(self):
        pod = {'metadata': {'name':'receiver','uid':'id','resourceVersion':'8'}, 'status': {'phase':'Running','conditions':[{'type':'Ready','status':'True'}]}}
        initial = {'checkpoint':{'applied_at':'2020-01-01T00:00:00Z', 'signature':'first', 'parent':{'content_hash':'parent'},'candidate':{'assignment':{'fence':1}}}, 'snapshot':{'assignment':{'fence':1},'checkpoint_valid_until':'2020-01-01T00:03:00Z', 'node_id':'node','facts':['old']}}
        for case in ('ok','same_disk','older_disk','new_parent','new_disk_assignment','new_assignment', 'new_deadline','new_node','pod_before','pod_after','bad_fresh_signature', 'other_failure','wrong_signature','unready_verifier','trust_change','still_wrong_authority'):
            with self.subTest(case=case):
                new = copy.deepcopy(initial)
                new['checkpoint'].update(applied_at='2020-01-01T00:01:00Z', signature='second')
                new['snapshot']['facts'] = ['fresh']
                if case == 'same_disk': new['checkpoint']['applied_at'] = initial['checkpoint']['applied_at']
                if case == 'older_disk': new['checkpoint']['applied_at'] = '2019-01-01T00:00:00Z'
                if case == 'new_parent': new['checkpoint']['parent'] = {}
                if case == 'new_disk_assignment': new['checkpoint']['candidate'] = {}
                if case == 'new_assignment': new['snapshot']['assignment'] = {}
                if case == 'new_deadline': new['snapshot']['checkpoint_valid_until'] = '2020-01-01T00:04:00Z'
                if case == 'new_node': new['snapshot']['node_id'] = 'replacement'
                if case == 'trust_change': new['signing_key_id'] = 'replacement'
                pods = [copy.deepcopy(pod),copy.deepcopy(pod)]
                if case.startswith('pod_'): pods[int(case=='pod_after')]['metadata']['uid'] = 'other'
                fault = recovery.DNSObservationRejected({'other_failure':'temporal_ordering', 'wrong_signature':'artifact_authentication'}.get(case,'authority_mismatch'))
                follow = recovery.DNSObservationRejected('positive_proof') if case == 'bad_fresh_signature' else None
                bridge = fault if case == 'still_wrong_authority' else None
                with patch.object(recovery,'candidate_request',side_effect=[initial,new]) as read, \
                     patch.object(recovery,'verify_observation_input',side_effect=[fault,bridge,follow]) as verify, \
                     patch.object(transport,'read_json',side_effect=pods),patch.object(recovery.time,'sleep'):
                    method = recovery.verify_unready_predecessor if case=='unready_verifier' else recovery.verify_candidate
                    call = lambda:method({'pod':pod},{'namespace':'dns'},'/protected/verify')
                    if case == 'ok':
                        call()
                    else:
                        with self.assertRaises(recovery.DNSObservationRejected): call()
                    verified = 3 if case in ('ok','bad_fresh_signature','pod_after') else 2 if case == 'still_wrong_authority' else 1
                    self.assertEqual(verify.call_count,verified)
                    if verified >= 2:
                        stitched = verify.call_args_list[1].args[0]
                        self.assertIs(stitched['checkpoint'],new['checkpoint'])
                        self.assertIs(stitched['snapshot'],initial['snapshot'])
                    if verified == 3: self.assertIs(verify.call_args.args[0],new)
                    self.assertEqual(read.call_count, 1 if case in ('pod_before','other_failure', 'wrong_signature','unready_verifier') else 2)

    def config(self):
        config = fixtures.TransportTests().config()
        config['apiVersion'] = 'transport.fugue.dev/v2'
        config['listeners'][0]['port'] = 53
        config['recovery'] = {'listener': 'listener', 'node_uid': '11111111-1111-1111-1111-111111111111', 'service_uid': '22222222-2222-2222-2222-222222222222', 'old_pod_uid': '33333333-3333-3333-3333-333333333333', 'candidate_pod_uid': '44444444-4444-4444-4444-444444444444', 'candidate_image': 'registry.example/dns@sha256:' + 'a' * 64, 'origin': 'https://api.example.test', 'api_address': '8.8.8.8'}
        return config

    def candidate(self):
        config = self.config()
        pod = fixtures.TransportTests().backend()
        pod['metadata']['uid'] = config['recovery']['candidate_pod_uid']
        container = pod['spec']['containers'][0]
        container['image'] = config['recovery']['candidate_image']
        container['env'] = [{'name': 'FUGUE_DNS_CACHE_PATH', 'value': '/state/cache'}, {'name': 'FUGUE_EDGE_GROUP_ID', 'value': 'group'}, {'name': 'FUGUE_BUNDLE_SIGNING_KEY_ID', 'value': 'key'}, {'name': 'FUGUE_BUNDLE_SIGNING_KEY', 'valueFrom': {'secretKeyRef': {'name': 'signing', 'key': 'key'}}}]
        return {'pod': pod, 'snapshot': fixtures.TransportTests().snapshot(), 'snapshot_path': '/api/v1/namespaces/system/pods/candidate:8080/proxy/runtime-facts'}

    def publication(self, snapshot):
        assignment = snapshot['assignment']
        return {'artifact': {'artifact_kind': 'release_set', 'scope_key': 'global', 'status': 'validated', 'id': assignment['release_set_id'], 'content_hash': snapshot['parent_digest'], 'generation': 'generation'},
                'release': {'artifact_kind': 'release_set', 'scope_key': 'global', 'status': 'active', 'release_channel': 'full', 'artifact_id': assignment['release_set_id'], 'id': assignment['artifact_release_id'], 'fencing_token': assignment['fencing_token'], 'verification_state': 'verified', 'verified_lkg_generation': 'generation'}}

    def test_recovery_requires_explicit_distinct_instances_and_https(self):
        config = self.config()
        fixtures.TransportTests().load(config)
        for mutate in [lambda value: value['recovery'].update(candidate_pod_uid=value['recovery']['old_pod_uid']), lambda value: value['recovery'].update(candidate_image='registry.example/dns:latest'), lambda value: value['recovery'].update(origin='http://api.example.test'), lambda value: value['listeners'][0].update(targetPort=15353), lambda value: value['recovery'].update(skip_verification=True)]:
            altered = copy.deepcopy(config)
            mutate(altered)
            with self.assertRaises(ValueError):
                fixtures.TransportTests().load(altered)

    def test_explicit_diagnostic_listener_uses_the_same_verified_recovery(self):
        config = self.config()
        config['listeners'][0]['port'] = 15353
        fixtures.TransportTests().load(config)
        config['recovery']['candidate_image'] = 'unverified:latest'
        with self.assertRaises(ValueError):
            fixtures.TransportTests().load(config)

    def test_multiple_recoveries_bind_distinct_explicit_listeners(self):
        config = self.config()
        config['apiVersion'] = 'transport.fugue.dev/v3'
        config['verifier_revision'] = 'a' * 40
        config['recoveries'] = [config.pop('recovery')]
        listener = copy.deepcopy(config['listeners'][0])
        listener['name'], listener['port'] = 'second-listener', 15353
        config['listeners'].append(listener)
        second = dict(config['recoveries'][0], listener=listener['name'])
        config['recoveries'].append(second)
        fixtures.TransportTests().load(config)
        for change in [lambda c: c['recoveries'].append(second), lambda c: c['recoveries'][1].update(candidate_image='unverified:latest'), lambda c: c['recoveries'][1].update(listener='unknown'), lambda c: c.update(recovery=second), lambda c: c.update(recoveries=[])]:
            altered = copy.deepcopy(config)
            change(altered)
            with self.assertRaises(ValueError):
                fixtures.TransportTests().load(altered)

    def test_multiple_recovery_apply_requires_prewrite_evidence(self):
        config = self.config()
        config['apiVersion'] = 'transport.fugue.dev/v3'
        config['verifier_revision'] = 'a' * 40
        config['recoveries'] = [config.pop('recovery')]
        with patch.object(transport, 'kubectl') as kube:
            with self.assertRaisesRegex(ValueError, 'prewrite evidence'):
                transport.reconcile(config, apply=True)
            kube.assert_not_called()

    def test_recovery_witness_uses_only_the_matching_listener_identity(self):
        config = self.config()
        config['apiVersion'] = 'transport.fugue.dev/v3'
        config['verifier_revision'] = 'a' * 40
        first = config.pop('recovery')
        config['recoveries'] = [first, dict(first, listener='other-listener', candidate_pod_uid='55555555-5555-5555-5555-555555555555')]
        listener = dict(config['listeners'][0], name='other-listener')
        current = {'spec': {'selector': {'app': 'old'}}}
        node = {'metadata': {'name': 'node', 'uid': 'uid'}, 'status': {'addresses': [{'address': listener['address']}]}}
        with patch.object(transport, 'read_json', return_value={'items': [node]}), patch.object(recovery, 'witness', return_value={'verified': True}) as verify:
            self.assertEqual(transport.handoff_witness(config, listener, current), {'verified': True})
            self.assertEqual(verify.call_args.args[0]['recovery'], config['recoveries'][1])

    def test_recovery_rechecks_publication_until_verified_with_a_bound(self):
        config = self.config()
        listener = config['listeners'][0]
        current = {'spec': {'selector': {'app': 'old'}}}
        node = {'metadata': {'name': 'node', 'uid': 'uid'}, 'status': {'addresses': [{'address': listener['address']}]}}
        pending = ValueError('DNS recovery candidate does not match current verified full authority')
        for failures, succeeds in [(2, True), (transport.RECOVERY_ATTEMPTS, False)]:
            outcomes = [pending] * failures + ([{'verified': True}] if succeeds else [])
            with patch.object(transport, 'read_json', return_value={'items': [node]}), patch.object(recovery, 'witness', side_effect=outcomes) as verify, patch.object(transport.time, 'sleep'):
                if succeeds:
                    self.assertEqual(transport.handoff_witness(config, listener, current), {'verified': True})
                else:
                    with self.assertRaisesRegex(ValueError, 'current verified full authority'):
                        transport.handoff_witness(config, listener, current)
                self.assertEqual(verify.call_count, failures + int(succeeds))
        with patch.object(transport, 'read_json', return_value={'items': [node]}), patch.object(recovery, 'witness', side_effect=ValueError('candidate identity or image changed')) as verify, patch.object(transport.time, 'sleep'):
            with self.assertRaisesRegex(ValueError, 'identity'):
                transport.handoff_witness(config, listener, current)
            self.assertEqual(verify.call_count, 1)

    def test_recovery_rejects_noncurrent_unverified_or_foreign_authority(self):
        snapshot = self.candidate()['snapshot']
        publication = self.publication(snapshot)
        recovery.validate_publication(snapshot, publication)
        for mutate in [lambda value: value['release'].update(fencing_token=999), lambda value: value['artifact'].update(content_hash='sha256:' + 'f' * 64), lambda value: value['release'].update(verification_state='pending'), lambda value: value['release'].update(verified_lkg_generation='older'), lambda value: value['release'].update(status='revoked'), lambda value: value['release'].update(scope_key='foreign')]:
            altered = copy.deepcopy(publication)
            mutate(altered)
            with self.assertRaises(ValueError):
                recovery.validate_publication(snapshot, altered)

    def test_verification_uses_secret_stdin_and_refuses_verifier_failure(self):
        candidate, config = self.candidate(), self.config()
        def read(*arguments):
            if arguments[:2] == ('get', 'secret'):
                return {'data': {'key': base64.b64encode(b'synthetic-verification-material').decode()}}
            if arguments[:2] == ('get', '--raw'):
                self.assertEqual(arguments[2], candidate['snapshot_path'])
                return candidate['snapshot']
            self.assertEqual(arguments[-2:], ('cat', '/state/cache.platform-serving.json'))
            return {'schema': 'synthetic-checkpoint'}
        def verify(arguments, **options):
            self.assertEqual(arguments, ['/approved/verify'])
            request = json.loads(options['input'])
            self.assertEqual(request['signing_key'], 'synthetic-verification-material')
            self.assertEqual(request['snapshot'], candidate['snapshot'])
            self.assertTrue(options['capture_output'])
            return subprocess.CompletedProcess(arguments, 0, '{"verified":true}\n', '')
        with patch.object(transport, 'read_json', side_effect=read), patch.dict(os.environ, FUGUE_DNS_OBSERVATION_VERIFIER='/approved/verify'):
            with patch.object(recovery.subprocess, 'run', side_effect=verify):
                recovery.verify_candidate(candidate, config)
            with patch.object(recovery.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1, '', 'synthetic-verification-material')):
                with self.assertRaisesRegex(ValueError, 'failed cryptographic') as failure:
                    recovery.verify_candidate(candidate, config)
                self.assertNotIn('synthetic-verification-material', str(failure.exception))

    def test_recovery_rechecks_pod_identity_and_never_bypasses_healthy_handoff(self):
        for scenario in ['valid', 'healthy', 'replacement']:
            candidate, config = self.candidate(), self.config()
            old = copy.deepcopy(candidate['pod'])
            old['metadata'].update(name='old', uid=config['recovery']['old_pod_uid'])
            old['status']['conditions'][0]['status'] = 'True' if scenario == 'healthy' else 'False'
            node = {'metadata': {'name': 'node', 'uid': config['recovery']['node_uid']}}
            current = {'metadata': {'uid': config['recovery']['service_uid']}, 'spec': {'selector': {'app': 'old'}}}
            def read(*arguments):
                if arguments[:2] == ('get', 'pods'):
                    return {'items': [old]}
                result = copy.deepcopy(old if arguments[2] == 'old' else candidate['pod'])
                if scenario == 'replacement':
                    result['metadata']['resourceVersion'] = 'changed'
                return result
            with patch.object(transport, 'read_json', side_effect=read), patch.object(transport, 'handoff_backend', return_value=candidate), \
                    patch.object(recovery, 'verify_candidate') as verify, patch.object(recovery, 'current_publication', return_value=self.publication(candidate['snapshot'])):
                if scenario == 'valid':
                    observed = recovery.witness(config, config['listeners'][0], current, node)
                    self.assertTrue(observed['recovery'])
                    verify.assert_called_once()
                else:
                    with self.assertRaises(ValueError):
                        recovery.witness(config, config['listeners'][0], current, node)
                    if scenario == 'healthy':
                        verify.assert_not_called()

    def test_unready_witness_cannot_be_used_as_serving_proof(self):
        candidate, config = self.candidate(), self.config()
        for method, flags, output in [(recovery.verify_unready_predecessor, ['--verify-unready-predecessor'], '{"verified_unready_predecessor":true,"authorizes_traffic":false}'), (recovery.verify_candidate, [], '{"verified":true}'), (recovery.verify_expired_predecessor, ['--verify-expired-predecessor'], '{"verified_expired_predecessor":true,"authorizes_traffic":false}')]:
            with self.subTest(method=method.__name__), patch.object(recovery, 'candidate_request', return_value={}), \
                    patch.object(recovery.subprocess, 'run') as run:
                run.return_value = subprocess.CompletedProcess([], 0, output, '')
                method(candidate, config, '/approved/verify')
                self.assertEqual(run.call_args.args[0], ['/approved/verify'] + flags)
                foreign = '{"verified":true}' if flags else '{"verified_unready_predecessor":true,"authorizes_traffic":false}'
                run.return_value = subprocess.CompletedProcess([], 0, foreign, '')
                with self.assertRaises(recovery.DNSObservationRejected):
                    method(candidate, config, '/approved/verify')

    def test_unchanged_unready_listener_does_not_block_another_configuration(self):
        config = fixtures.TransportTests().config()
        old = transport.service(config, config['listeners'][0])
        old['metadata'].update(uid='existing', resourceVersion='3')
        config['generation'] = 2
        calls = []
        def kube(*arguments, body=None):
            calls.append(arguments)
            if arguments[:2] == ('get', 'services'):
                return json.dumps({'items': [old]})
            if arguments[:2] == ('get', 'service'):
                return json.dumps(old)
            self.fail('unchanged listener triggered health checks or writes')
        with patch.object(transport, 'kubectl', side_effect=kube):
            self.assertEqual(transport.reconcile(config, apply=True), 0)
        self.assertEqual(len(calls), 2)
