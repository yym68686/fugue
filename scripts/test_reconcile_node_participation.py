import contextlib
import copy
import datetime as dt
import json
from pathlib import Path
from shutil import copyfile
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import reconcile_node_participation as p


def policy():
    return dict(schema='fugue.automatic-node-participation/v1', generation=1, namespace='system', origin='https://api.example.test',
                readers={'guardian':'guardian', 'canary-prober':'canary'}, members=[dict(node='intermittent', node_uid='physical-uid', group='pool-a', component='worker-a', front='front', workers={'a':'worker-a', 'b':'worker-b'}, reason='network_unavailable', adopt_hold=True, stable_seconds=300, probes=[{'host':'one.example.test','path':'/'}, {'host':'two.example.test','path':'/health'}])])


class Participant(p.Participant):
    def __init__(self):
        c = policy()
        super().__init__(c, c['members'][0])
        self.value = {'metadata':dict(name='intermittent', uid='physical-uid', resourceVersion='10', labels={'fugue.io/role.edge':'true', 'fugue.io/edge-group-id':'pool-a'}, annotations={'unrelated':'preserve'}), 'status':{'conditions':[{'type':'Ready','status':'Unknown'}]}}
        self.writes = 0
        self.allowed = True
        self.final_record = 'current'
        self.lease_entries = 0

    def get(self, kind, name):
        if kind == 'node': return copy.deepcopy(self.value)
        if kind == 'daemonset': return {'metadata':{'name':name, 'uid':name+'-uid'}, 'spec':{'updateStrategy':{'type':'OnDelete'}, 'template':{'metadata':{'labels':{'fugue.io/edge-group-id':'pool-a'}}}}}
        raise AssertionError((kind,name))

    def kube(self, *args, body=None):
        if args[:2] == ('get','nodes'):
            other = copy.deepcopy(self.value)
            other['metadata'].update(name='reference', uid='reference-uid')
            other['metadata']['annotations'] = {}
            return json.dumps({'items':[self.value,other]})
        if args[:2] == ('patch','node'):
            ops = json.loads(args[args.index('-p')+1])
            self.assert_fence(ops)
            self.value['metadata']['annotations'] = ops[2]['value']
            self.value['metadata']['resourceVersion'] = str(int(self.value['metadata']['resourceVersion'])+1)
            self.writes += 1
            return json.dumps(self.value)
        raise AssertionError(args)

    def assert_fence(self, ops):
        assert ops[0] == {'op':'test','path':'/metadata/uid','value':self.value['metadata']['uid']}
        assert ops[1] == {'op':'test','path':'/metadata/resourceVersion','value':self.value['metadata']['resourceVersion']}
        assert self.lease_entries > 0

    def readers(self): return 2
    def public_service(self): return None
    def approved_network_recovery(self, not_before=None): return self.allowed
    def recovery_config(self): return {'authorityRecord':self.final_record, 'authorityUID':'authority-uid'}

    @contextlib.contextmanager
    def leases(self):
        self.lease_entries += 1
        try: yield []
        finally: self.lease_entries -= 1


class FinalRecovery:
    def __init__(self,c): self.c=c
    def snapshot(self): return ({}, {'code':'current'}, {'code':'current','updated_at':'2025-12-31T00:00:00Z'}, '', {}, {})


class ParticipationTests(unittest.TestCase):
    def test_api_runtime_can_start_without_front_release_entrypoints(self):
        repo = Path(__file__).resolve().parents[1]
        copy = next(line.split() for line in (repo / "Dockerfile.api").read_text().splitlines() if line.startswith("COPY scripts/") and line.endswith(" ./scripts/"))
        shipped = set(copy[1:-1])
        release_only = {"scripts/replace_front_executor.py", "scripts/handoff_front_serving_transport.py"}
        self.assertTrue(shipped.isdisjoint(release_only))
        registry = json.loads((repo / "deploy/releases/components.json").read_text())
        api_roots = next(item["sourceRoots"] for item in registry["components"] if item["id"] == "api")
        self.assertTrue(shipped <= set(api_roots))
        self.assertTrue(release_only.isdisjoint(api_roots))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "scripts").mkdir()
            for path in shipped:
                copyfile(repo / path, root / path)
            for module in ("reconcile_node_participation", "run_node_worker_handoff"):
                with self.subTest(module=module):
                    run = subprocess.run([sys.executable, "-E", "-B", "-m", "scripts." + module, "--help"], cwd=root, capture_output=True, text=True, timeout=10)
                    self.assertEqual(run.returncode, 0, run.stderr)

    def test_policy_requires_bounded_uid_bound_automatic_intent(self):
        p.validate(policy())
        mutations=[lambda c:c.update(generation=True),lambda c:c.update(origin='http://api.example.test'),lambda c:c.update(origin='https://user:secret@api.example.test'),lambda c:c['members'][0].update(reason='maintenance'),lambda c:c['members'][0].update(stable_seconds=0),lambda c:c['members'][0].update(node_uid=''),lambda c:c['members'].append(copy.deepcopy(c['members'][0])),lambda c:c['members'][0]['probes'].pop(),lambda c:c['members'][0]['probes'][0].update(path='/\nunsafe')]
        for change in mutations:
            c=policy();change(c)
            with self.assertRaises(ValueError):p.validate(c)

    @patch.object(p,'Recovery',FinalRecovery)
    def test_offline_recovery_readmission_and_next_outage_require_no_manual_change(self):
        member=Participant()
        at=dt.datetime(2026,1,1,tzinfo=dt.timezone.utc)
        with patch.object(p,'now',return_value=at), patch.object(p,'reconcile',return_value={'verified':True}) as recover:
            self.assertEqual(member.run(True)['state'],'offline')
            self.assertIn(p.ANNOTATION,member.value['metadata']['annotations'])
            before=member.writes
            self.assertEqual(member.run(True)['state'],'offline')
            self.assertEqual(member.writes,before)
            member.value['status']['conditions'][0]['status']='True'
            self.assertEqual(member.run(True)['state'],'recovering')
            self.assertEqual(member.run(True)['state'],'recovering')
            recover.assert_not_called()
        with patch.object(p,'now',return_value=at+dt.timedelta(seconds=301)), patch.object(p,'reconcile',return_value={'verified':True}) as recover:
            self.assertEqual(member.run(True)['state'],'active')
            recover.assert_called_once()
            self.assertNotIn(p.ANNOTATION,member.value['metadata']['annotations'])
            self.assertEqual(member.value['metadata']['annotations']['unrelated'],'preserve')
            before=member.writes
            self.assertEqual(member.run(True)['state'],'active')
            self.assertEqual(member.writes,before)
            member.value['status']['conditions'][0]['status']='Unknown'
            self.assertEqual(member.run(True)['state'],'offline')
            self.assertIn(p.ANNOTATION,member.value['metadata']['annotations'])

    def test_preview_and_manual_maintenance_never_change_node(self):
        member=Participant()
        self.assertEqual(member.run(False)['state'],'offline')
        self.assertEqual(member.writes,0)
        member.value['metadata']['annotations'][p.ANNOTATION]=json.dumps(dict(p.hold(member.config),reason='maintenance'))
        with self.assertRaisesRegex(ValueError,'Manual'):member.run(True)
        self.assertEqual(member.writes,0)
        member.value['metadata']['uid']='replacement'
        with self.assertRaisesRegex(ValueError,'physical identity'):member.run(True)

    def test_handoff_observation_fails_if_public_service_changed_during_readback(self):
        member = Participant()
        before = {"metadata": {"uid": "service-a", "resourceVersion": "10"}}
        after = {"metadata": {"uid": "service-a", "resourceVersion": "11"}}
        with patch.object(member, "public_service", side_effect=[(object(), before), (object(), after)]), \
             patch.object(p, "read_edge_node", return_value={}), \
             patch.object(p, "observe_handoff_participation", return_value={"global_dns": "excluded"}):
            with self.assertRaisesRegex(ValueError, "changed across handoff"):
                member.observe_handoff()
        self.assertEqual(member.writes, 0)

    def test_handoff_observation_cannot_be_combined_with_apply(self):
        with patch.object(sys, "argv", ["observe", "unused.json", "--observe-handoff", "--apply"]), \
             patch.object(sys.stderr, "write") as stderr, self.assertRaises(SystemExit):
            p.main()
        self.assertIn("handoff observation cannot apply changes", "".join(c.args[0] for c in stderr.call_args_list))

    @patch.object(p,'Recovery',FinalRecovery)
    def test_failed_or_expired_network_evidence_keeps_hold(self):
        member=Participant();member.value['status']['conditions'][0]['status']='True'
        member.value['metadata']['annotations'][p.ANNOTATION]=p.canonical(p.hold(member.config))
        at=dt.datetime(2026,1,1,tzinfo=dt.timezone.utc)
        with patch.object(p,'now',return_value=at):member.run(True)
        with patch.object(p,'now',return_value=at+dt.timedelta(seconds=301)),patch.object(p,'reconcile',return_value={'verified':True}):
            member.allowed=False
            self.assertEqual(member.run(True)['state'],'recovering')
            self.assertIn(p.ANNOTATION,member.value['metadata']['annotations'])
            member.allowed=True
            with patch.object(FinalRecovery,'snapshot',return_value=({}, {'code':'current'}, {'code':'old'},'',{},{})):
                with self.assertRaisesRegex(ValueError,'catch-up'):member.run(True)
            self.assertIn(p.ANNOTATION,member.value['metadata']['annotations'])

    def test_node_local_recovery_readmits_without_legacy_workloads(self):
        member = Participant()
        first = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        public = (object(), {'spec': {'externalIPs': ['9.9.9.9']}})
        snap = {'activation': {'updated_at': first.isoformat()}, 'address': '9.9.9.9'}
        with patch.object(member, 'public_service', return_value=public), \
                patch.object(p, 'read_edge_node', return_value={'observation': {'heartbeat_fresh': True}}), \
                patch.object(member, 'node_local_snapshot', return_value=snap), \
                patch.object(member, 'approved_network_recovery', return_value=True), \
                patch.object(member, 'require_settled_group'), \
                patch.object(p.worker_driver.front, 'proof', return_value={'edge': 'intermittent', 'group': 'pool-a'}) as probe, \
                patch.object(p, 'validate_retained_workload') as legacy:
            with patch.object(p, 'now', return_value=first):
                self.assertEqual(member.run(True)['state'], 'offline')
                member.value['status']['conditions'][0]['status'] = 'True'
                self.assertEqual(member.run(True)['state'], 'recovering')
            with patch.object(p, 'now', return_value=first + dt.timedelta(seconds=301)):
                self.assertEqual(member.run(True)['code']['mode'], 'node-local')
            self.assertNotIn(p.ANNOTATION, member.value['metadata']['annotations'])
            probe.assert_not_called()
            legacy.assert_not_called()

    def test_release_facts_do_not_promote_a_probe_or_an_old_request(self):
        participant, cluster = Participant(), Mock(ns='system')
        at = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        source, digest = 'a'*40, 'sha256:'+'b'*64
        intent = dict(state='allowed', recovery_state='recovering', evaluated_at=at.isoformat())
        observed = dict(public_ipv4='192.0.2.5', observation=dict(heartbeat_fresh=True, eligible=True, admission_allows_dns=True,
                        fresh_until=(at+dt.timedelta(minutes=1)).isoformat(), dns_admission_intent=intent))
        public = cluster, dict(spec=dict(externalIPs=['192.0.2.5']))
        worker = dict(metadata=dict(annotations={'fugue.pro/source-commit': source}, uid='new'),
                      spec=dict(containers=[dict(name='edge', image='runtime@'+digest)]))
        cluster.service_front.return_value = ({'metadata': {'name': 'front'}}, 'endpoint')
        state = dict(generation=3, active_slot='b', worker_source_commit=source, worker_image_digest=digest,
                     updated_at=(at-dt.timedelta(seconds=5)).isoformat())
        with patch.object(p, 'now', return_value=at), patch.object(participant, 'group_workers', return_value=[worker]), \
             patch.object(participant, 'activation', return_value=(state, None)), \
             patch.object(p.worker_driver, 'pin_image', return_value={'started_at': (at-dt.timedelta(minutes=1)).isoformat()}), \
             patch.object(p.worker_driver, 'peer_serving_identity', return_value=dict(state, activation_generation=3)), \
             patch.object(p.worker_driver, 'peer_selected_worker', return_value='old') as selected:
            def observe():
                return participant.observe_release(public, observed, source, digest)
            first = observe()
            self.assertTrue(first['worker_installed'])
            self.assertFalse(first['front_selected'])
            self.assertTrue(first['dns_eligible'])
            self.assertIsNone(first['dns_consumer_applied'])
            selected.return_value = 'new'
            intent.update(serving_evidence='included_in_verified_full', recovery_last_result='capacity_verified',
                          recovery_last_success_at=at.isoformat(), recovery_state='ready')
            self.assertTrue(observe()['dns_consumer_applied'])
            self.assertIsNone(observe()['business_success'])
            intent.update(recovery_last_result='passive_forward_verified', recovery_last_success_at=state['updated_at'])
            self.assertIsNone(observe()['business_success'])
            intent['recovery_last_success_at'] = at.isoformat()
            self.assertTrue(observe()['business_success'])
            observed['public_ipv4'] = '192.0.2.7'
            self.assertIsNone(observe()['dns_consumer_applied'])
            self.assertIsNone(observe()['business_success'])
            selected.side_effect = ValueError('unknown endpoint')
            self.assertIsNone(observe()['front_selected'])
            self.assertEqual(participant.writes, 0)

    def test_trial_needs_fresh_verified_membership_without_business_success(self):
        member = Participant()
        stamp = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        intent = dict(state='allowed', recovery_state='recovering', evaluated_at=stamp.isoformat())
        node = dict(observation=dict(heartbeat_fresh=True, admission_allows_dns=True, eligible=True,
                                     fresh_until=(stamp+dt.timedelta(minutes=1)).isoformat(), dns_admission_intent=intent))
        check = p.Participant.approved_network_recovery
        with patch.object(p, 'now', return_value=stamp), patch.object(p, 'read_edge_node', return_value=node):
            self.assertFalse(check(member, stamp))
            intent['serving_evidence'] = 'included_in_verified_full'
            self.assertTrue(check(member, stamp))
            self.assertFalse(check(member, stamp+dt.timedelta(seconds=1)))
            node['draining'] = True
            self.assertFalse(check(member, stamp))

    def test_pre_outage_network_sample_does_not_readmit_current_worker(self):
        member = Participant()
        first = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        checked = first + dt.timedelta(seconds=306)
        origin = (object(), {'spec': {'externalIPs': ['9.9.9.9']}})
        snap = {'activation': {'updated_at': (first-dt.timedelta(days=1)).isoformat()}, 'address': '9.9.9.9'}
        intent = {'state': 'allowed', 'recovery_last_success_at': (first-dt.timedelta(seconds=2)).isoformat()}
        obs = {'observation': {'heartbeat_fresh': True, 'admission_allows_dns': True, 'eligible': True, 'fresh_until': (checked+dt.timedelta(seconds=60)).isoformat(), 'dns_admission_intent': intent}}
        with patch.object(member, 'public_service', return_value=origin), \
                patch.object(member, 'node_local_snapshot', return_value=snap), \
                patch.object(member, 'approved_network_recovery', p.Participant.approved_network_recovery.__get__(member)), \
                patch.object(p, 'read_edge_node', return_value=obs), \
                patch.object(member, 'require_settled_group'), \
                patch.object(p.worker_driver.front, 'proof', return_value={'edge': 'intermittent', 'group': 'pool-a'}) as probe:
            with patch.object(p, 'now', return_value=first):
                self.assertEqual(member.run(True)['state'], 'offline')
                member.value['status']['conditions'][0].update(status='True', lastTransitionTime=first.isoformat())
                self.assertEqual(member.run(True)['state'], 'recovering')
            with patch.object(p, 'now', return_value=checked):
                self.assertEqual(member.run(True)['state'], 'recovering')
                self.assertIn(p.ANNOTATION, member.value['metadata']['annotations'])
                probe.assert_not_called()
                intent['recovery_last_success_at'] = (first+dt.timedelta(seconds=1)).isoformat()
                self.assertEqual(member.run(True)['state'], 'active')
            self.assertNotIn(p.ANNOTATION, member.value['metadata']['annotations'])
            probe.assert_not_called()

    def test_ready_node_enters_recovery_from_signed_exclusion_without_contacting_offline_front(self):
        member = Participant()
        member.value['status']['conditions'][0]['status'] = 'True'
        public = (object(), {'spec': {'externalIPs': ['9.9.9.9']}})
        intent = {'state': 'suspended', 'reason': 'network_unavailable', 'serving_evidence': 'not_evaluated'}
        observed = {'public_ipv4': '9.9.9.9', 'observation': {'heartbeat_fresh': False, 'dns_admission_intent': intent}}
        with patch.object(member, 'public_service', return_value=public), \
                patch.object(p, 'read_edge_node', return_value=observed), \
                patch.object(member, 'activation') as activation, \
                patch.object(member, 'recovery_config') as legacy:
            self.assertEqual(member.run(True)['state'], 'active')
            self.assertEqual(member.writes, 0)
            intent['serving_evidence'] = 'excluded_from_verified_full'
            intent['reason'] = 'maintenance'
            self.assertEqual(member.run(True)['state'], 'active')
            intent['reason'] = 'network_unavailable'
            observed['public_ipv4'] = '8.8.8.8'
            self.assertEqual(member.run(True)['state'], 'active')
            observed['public_ipv4'] = '9.9.9.9'
            self.assertEqual(member.run(True)['state'], 'offline')
            self.assertEqual(member.run(True)['state'], 'offline')
            self.assertEqual(member.writes, 1)
            observed['observation']['heartbeat_fresh'] = True
            self.assertEqual(member.run(True)['state'], 'recovering')
            self.assertEqual(member.run(True)['state'], 'recovering')
            self.assertIn(p.ANNOTATION, member.value['metadata']['annotations'])
            activation.assert_not_called()
            legacy.assert_not_called()

    def test_exclusion_lost_inside_release_leases_does_not_install_a_hold(self):
        member = Participant()
        member.value['status']['conditions'][0]['status'] = 'True'
        public = (object(), {'spec': {'externalIPs': ['9.9.9.9']}})
        excluded = {'public_ipv4': '9.9.9.9', 'observation': {'heartbeat_fresh': True, 'dns_admission_intent': {'state': 'suspended', 'reason': 'network_unavailable', 'serving_evidence': 'excluded_across_full_transition'}}}
        with patch.object(member, 'public_service', return_value=public), \
                patch.object(p, 'read_edge_node', side_effect=[excluded, {}]):
            with self.assertRaisesRegex(ValueError, 'phase changed'):
                member.run(True)
        self.assertEqual(member.writes, 0)


    def test_cold_start_enters_recovery_with_stale_heartbeat_only_with_exclusion(self):
        member = Participant()
        member.value['status']['conditions'][0]['status'] = 'True'
        member.member['cold_start'] = {}
        public = (object(), {'spec': {'externalIPs': ['192.0.2.10']}})
        intent = {'state': 'suspended', 'reason': 'network_unavailable', 'serving_evidence': 'excluded_from_verified_full'}
        value = {'public_ipv4': '192.0.2.10', 'observation': {'heartbeat_fresh': False, 'dns_admission_intent': intent}}
        hold = p.canonical(p.hold(member.config))
        with patch.object(p, 'read_edge_node', return_value=value):
            self.assertEqual(member.recovery_phase(member.value, public, hold), 'recovering')
            value['draining'] = True
            self.assertEqual(member.recovery_phase(member.value, public, hold), 'offline')
            value['draining'] = False
            intent.pop('serving_evidence')
            self.assertEqual(member.recovery_phase(member.value, public, hold), 'offline')

    def test_cold_start_binds_the_exact_retained_rollback(self):
        sha, image = 'a' * 40, 'sha256:' + 'b' * 64
        state = dict(schema='edge-front-group-activation/v1', edge_group_id='pool-a', generation=8, active_slot='a',
                     previous_slot='b', operation='rollback', rollback_of_generation=7, bundle_generation='bundle',
                     worker_source_commit=sha, worker_image_digest=image, authority='edge-control',
                     reason='verified retained rollback', updated_at='2026-01-01T00:00:00Z')
        record = 'sha256:' + 'c' * 64
        declaration = dict(previous_activation=state, authority_record=record)
        authority = dict(groupId='pool-a', currentRecordDigest=record, currentFrontGeneration=7, currentWorkerSlot='b',
                         currentBundleGeneration='bundle', currentWorkerSourceSha='b'*40, currentWorkerImageDigest='sha256:'+'c'*64,
                         previousWorkerSlot='a', previousWorkerSourceSha=sha, previousWorkerImageDigest=image)
        target = p.cold_target(declaration, authority)
        self.assertEqual((target['active_slot'], target['generation']), ('b', 7))
        self.assertNotIn('rollback_of_generation', target)
        state['rollback_of_generation'] = 6
        with self.assertRaisesRegex(ValueError, 'retained rollback'):
            p.cold_target(declaration, authority)

    def test_cold_start_repairs_then_replaces_once_and_waits_for_signed_recovery(self):
        member = Participant()
        old, new = 'old init', 'new init'
        member.member['cold_start'] = dict(old_init_sha256=p.digest(old), init_script=new, front_uid='front')
        init = {'name':'edge-workload-identity', 'command':['/bin/sh', '-ec'], 'args':[old]}
        worker = {'metadata':{'name':'worker-b', 'uid':'worker-uid', 'resourceVersion':'5'},
                  'spec':{'initContainers':[copy.deepcopy(init)]},
                  'status':{'initContainerStatuses':[{'name':init['name'], 'state':{'waiting':{'reason':'CrashLoopBackOff'}}}],
                            'containerStatuses':[{'name':name, 'state':{'terminated':{'finishedAt':'at'}}} for name in ('edge','caddy')]}}
        ds = {'metadata':{'name':'worker-ds', 'uid':'ds-uid', 'resourceVersion':'9', 'generation':1},
              'status':{'observedGeneration':1, 'desiredNumberScheduled':1, 'currentNumberScheduled':1}}
        state = {'updated_at':'2026-01-01T00:00:00Z'}
        observed = {'ds':ds, 'index':0, 'init':init, 'worker':worker, 'state':state, 'target':state,
                    'front':{'started_at':state['updated_at']}, 'selected':{'metadata':{'name':'front'}}}
        ingress = Mock()
        ingress.service_front.return_value = ({'metadata':{'uid':'front'}}, {})
        public = (ingress, {})
        since = p.timestamp(state['updated_at'])
        with patch.object(member, 'cold_inventory', return_value=observed), patch.object(member, 'cold_fence', return_value=member.value) as fence, \
             patch.object(member, 'kube') as kube, patch.object(member, 'transition_node') as transition, \
             patch.object(member, 'health'), patch.object(p, 'require_front_activation'), \
             patch.object(p.worker_driver, 'process', return_value={'started_at':state['updated_at']}), \
             patch.object(member, 'check_cold_readback'), patch.object(member, 'cold_worker_health') as health_check:
            self.assertEqual(member.run_cold_start(public, {}, since, False)['cold_start'], 'replace_stopped_worker')
            kube.assert_not_called()
            fence.side_effect = ValueError('Cold start requires current signed DNS exclusion')
            with self.assertRaisesRegex(ValueError, 'DNS exclusion'):
                member.run_cold_start(public, {}, since, True)
            kube.assert_not_called()
            fence.side_effect = None
            self.assertEqual(member.run_cold_start(public, {}, since, True)['cold_start'], 'init_template_repaired')
            init['args'] = [new]
            self.assertEqual(member.run_cold_start(public, {}, since, True)['cold_start'], 'worker_replacement_requested')
            request = json.loads(kube.call_args.kwargs['body'])
            self.assertEqual(request['preconditions'], {'uid':'worker-uid', 'resourceVersion':'5'})
            worker['spec']['initContainers'][0]['args'] = [new]
            member.allowed = False
            self.assertEqual(member.run_cold_start(public, {}, since, True)['cold_start'], 'waiting_for_signed_recovery')
            self.assertEqual(kube.call_count, 2)
            transition.assert_not_called()
            member.allowed = True
            health_check.side_effect = ValueError('wrong route')
            with self.assertRaisesRegex(ValueError, 'wrong route'):
                member.run_cold_start(public, {}, since, True)
            transition.assert_not_called()
            health_check.side_effect = None
            self.assertEqual(member.run_cold_start(public, {}, since, True)['state'], 'active')
            transition.assert_called_once_with(member.value, 'active', remove_hold=True,
                                               completed_cold_start=p.digest(p.canonical(member.member['cold_start'])))

    def test_worker_release_requires_owned_recovery_and_verified_exclusion(self):
        member = Participant()
        member.member['cold_start'] = {'init_script': 'new'}
        member.value['status']['conditions'][0]['status'] = 'True'
        with member.leases():
            member.transition_node(member.node(), 'recovering', completed_cold_start=p.digest(p.canonical(member.member['cold_start'])))
        service = {'spec': {'externalIPs': ['192.0.2.1']}}
        intent = dict(state='suspended', reason=member.member['reason'], serving_evidence='excluded_from_verified_full')
        observed = dict(public_ipv4='192.0.2.1', observation=dict(heartbeat_fresh=True, dns_admission_intent=intent))
        self.assertTrue(member.worker_release_eligible(member.node(), service, observed))
        for target, key, value in [(intent, 'serving_evidence', None), (observed, 'draining', True),
                                   (observed['observation'], 'heartbeat_fresh', False),
                                   (member.member, 'reason', 'maintenance'),
                                   (member.member['cold_start'], 'init_script', 'changed'),
                                   (member.value['metadata'], 'uid', 'replacement')]:
            with self.subTest(key=key), patch.dict(target, {key: value}):
                self.assertFalse(member.worker_release_eligible(member.value, service, observed))

    def test_worker_release_waits_for_passive_readmission_without_repeated_writes(self):
        member = Participant()
        member.allowed = False
        member.member['cold_start'] = {'init_script': 'new'}
        since = p.now() - dt.timedelta(minutes=10)
        member.value['status']['conditions'][0].update(status='True', lastTransitionTime=since.isoformat())
        with member.leases():
            member.transition_node(member.node(), 'recovering', since=since.isoformat(),
                                   completed_cold_start=p.digest(p.canonical(member.member['cold_start'])))
        service = {'spec': {'externalIPs': ['192.0.2.1']}}
        intent = dict(state='suspended', reason=member.member['reason'], serving_evidence='excluded_from_verified_full')
        observed = dict(public_ipv4='192.0.2.1', observation=dict(heartbeat_fresh=True, dns_admission_intent=intent))
        snapshot = {'activation': {'updated_at': since.isoformat()}}
        with patch.object(member, 'public_service', return_value=(object(), service)), \
                patch.object(member, 'node_local_snapshot', return_value=snapshot), \
                patch.object(member, 'require_settled_group'), patch.object(p, 'read_edge_node', return_value=observed):
            self.assertEqual(member.run(True)['worker_release'], 'eligible')
            self.assertNotIn(p.ANNOTATION, member.value['metadata']['annotations'])
            writes = member.writes
            self.assertEqual(member.run(True)['state'], 'recovering')
            intent['state'] = 'allowed'
            self.assertEqual(member.run(True)['state'], 'recovering')
            self.assertEqual(member.writes, writes)
            member.allowed = True
            self.assertEqual(member.run(True)['state'], 'active')
            self.assertEqual(json.loads(member.value['metadata']['annotations'][p.STATE])['phase'], 'active')

    def test_cold_activation_requires_current_authority_and_exact_target(self):
        member = Participant()
        declaration = dict(authority_uid='owner', authority_record='current')
        member.member['cold_start'] = declaration
        with member.leases():
            member.transition_node(member.node(), 'recovering', completed_cold_start=p.digest(p.canonical(declaration)))
        state = dict(reason='Recover cold member to committed authority', generation=3, updated_at='now')
        owner = dict(metadata=dict(uid='owner', labels={'fugue.pro/authority-store': 'true'}),
                     data={'authority.json': json.dumps(dict(currentRecordDigest='current'))})
        node = member.node()
        with patch.object(member, 'node', return_value=node), patch.object(member, 'get', return_value=owner), \
                patch.object(p, 'cold_target', return_value=state):
            self.assertTrue(member.committed_cold_activation(state))
            self.assertFalse(member.committed_cold_activation(dict(state, generation=4)))
            owner['data']['authority.json'] = json.dumps(dict(currentRecordDigest='new'))
            self.assertFalse(member.committed_cold_activation(state))

    def test_completed_cold_start_does_not_override_later_outages(self):
        member = Participant()
        member.member['cold_start'] = {'init_script': 'new'}
        self.assertTrue(member.pending_cold_start(member.value))
        completed = p.digest(p.canonical(member.member['cold_start']))
        with member.leases():
            member.transition_node(member.node(), 'active', remove_hold=True, completed_cold_start=completed)
            member.transition_node(member.node(), 'offline')
        self.assertFalse(member.pending_cold_start(member.value))
        member.member['cold_start'] = {'init_script': 'revised'}
        self.assertTrue(member.pending_cold_start(member.value))


if __name__=='__main__':unittest.main()
