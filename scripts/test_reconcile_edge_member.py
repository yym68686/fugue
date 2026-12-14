import copy
import contextlib
import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts.reconcile_edge_member import ACTIVATION_CAS, Recovery, canonical, digest, now, validate, validate_inactive_refresh, retained_source, require_activation_writer, require_idle_front, verify_pair
from scripts.reconcile_edge_member import STANDBY_ONLY, reconcile
import base64


def fixture():
    state = {'schema': 'edge-front-group-activation/v1', 'edge_group_id': 'group-a', 'generation': 10, 'active_slot': 'b', 'previous_slot': 'a', 'bundle_generation': 'bundle.p10.r1', 'worker_source_commit': 'a' * 40, 'worker_image_digest': 'sha256:' + 'b' * 64, 'authority': 'edge-control', 'operation': 'promote', 'reason': 'Committed group promotion', 'updated_at': '2026-01-01T00:00:00Z'}
    previous = dict(state, generation=3, active_slot='a', previous_slot='b')
    authority = dict(groupId='group-a', currentFrontGeneration=10, currentWorkerSlot='b', currentWorkerSourceSha='a'*40, currentWorkerImageDigest='sha256:'+'b'*64, currentBundleGeneration='bundle.p10.r1', currentRecordDigest='sha256:'+'c'*64)
    config = dict(schema='fugue.edge-member-recovery/v1', namespace='system', component='edge-worker-a', group='group-a', node='node-returned',
                  front='front-returned', frontUID='front-uid', worker='worker-returned', workerUID='worker-uid', referenceFront='front-reference', referenceFrontUID='reference-front-uid',
                  referenceWorker='worker-reference', referenceWorkerUID='reference-worker-uid', authorityUID='authority-uid', authorityRecord=authority['currentRecordDigest'],
                  previousState=copy.deepcopy(previous), activationPath='/var/lib/fugue-edge-front/activation.json', workerPort=28443,
                  probes=[{'host':'app.example.test','path':'/'},{'host':'api.example.test','path':'/'}])
    return config, authority, state, previous


def inactive_fixture():
    c, authority, target, previous = fixture()
    c['refreshInactiveWorker'] = dict(daemonset='workers-b', daemonsetUID='workload-uid', nodeUID='node-uid')
    images = dict(edge='registry.example.test/worker@' + target['worker_image_digest'], caddy='registry.example.test/caddy@sha256:' + 'd' * 64)
    def worker(name, uid, node):
        containers = [dict(name=k, image=v, ports=[dict(name='https-slot', protocol='TCP', containerPort=28443)] if k == 'caddy' else []) for k, v in images.items()]
        return dict(metadata=dict(name=name, uid=uid, namespace=c['namespace'], resourceVersion='1', labels={'fugue.io/edge-group-id': c['group'], 'fugue.io/edge-slot': 'b'}, annotations={'fugue.pro/source-commit': target['worker_source_commit']}, ownerReferences=[dict(kind='DaemonSet', name='workers-b', uid='workload-uid', controller=True)]),
                    spec=dict(nodeName=node, containers=containers), status=dict(phase='Running', podIP='10.0.0.1', containerStatuses=[dict(name=k, ready=True, imageID=v, state=dict(running={'startedAt':'2026-01-01T00:00:00Z'})) for k,v in images.items()]))
    reference = worker(c['referenceWorker'], c['referenceWorkerUID'], 'node-reference')
    old = worker(c['worker'], c['workerUID'], c['node'])
    old['metadata']['annotations']['fugue.pro/source-commit'] = 'f' * 40
    old['spec']['containers'][0]['image'] = 'registry.example.test/worker@sha256:' + 'e' * 64
    old['status']['containerStatuses'][0]['imageID'] = old['spec']['containers'][0]['image']
    ds = dict(metadata=dict(name='workers-b', uid='workload-uid', namespace=c['namespace']), spec=dict(updateStrategy=dict(type='OnDelete'), template=dict(metadata=copy.deepcopy(reference['metadata']), spec=dict(containers=copy.deepcopy(reference['spec']['containers']), nodeSelector={'role': 'edge'}))))
    node = dict(metadata=dict(name=c['node'], uid='node-uid', labels={'role': 'edge'}), spec={})
    return c, ds, node, target, previous, old, reference


class MemberRecoveryTest(unittest.TestCase):
    def test_prepare_only_exact_rollback_cannot_authorize_regular_recovery(self):
        c, a, target, prev = self.standby_fixture()
        validate(c, a, target, prev)
        for change in (lambda x: x[0].update(retainedPrevious=True),
                       lambda x: x[0].update(refreshInactiveWorker={}),
                       lambda x: x[1].update(previousWorkerSourceSha='0'*40),
                       lambda x: x[1].update(previousFrontGeneration=True),
                       lambda x: x[1].update(previousRecordDigest=x[1]['currentRecordDigest']),
                       lambda x: x[2].update(operation='rollback'),
                       lambda x: x[3].update(rollback_of_generation=9),
                       lambda x: x[3].update(generation=12),
                       lambda x: x[3].update(active_slot='b')):
            args = copy.deepcopy([c, a, target, prev])
            change(args)
            args[0]['previousState'] = copy.deepcopy(args[3])
            with self.assertRaises(ValueError):
                validate(*args)
        c.pop('nodeUID')
        c.update(schema='fugue.edge-member-recovery/v1')
        with self.assertRaisesRegex(ValueError, 'strictly older'):
            validate(c, a, target, prev)

    @staticmethod
    def standby_fixture():
        c, a, target, prev = fixture()
        prev.update(generation=11, rollback_of_generation=10, operation='rollback', worker_source_commit='f'*40, worker_image_digest='sha256:'+'e'*64)
        a.update(previousFrontGeneration=9, previousRecordDigest='sha256:'+'d'*64, previousWorkerSlot='a', previousWorkerSourceSha=prev['worker_source_commit'], previousWorkerImageDigest=prev['worker_image_digest'], previousBundleGeneration='bundle.p8.r1')
        c.update(schema=STANDBY_ONLY, nodeUID='10000000-0000-0000-0000-000000000000', previousState=copy.deepcopy(prev))
        return c, a, target, prev

    def test_standby_uses_only_preparation_and_requires_stable_real_proofs(self):
        c, _, target, prev = self.standby_fixture()
        def pod(key, node, names):
            return dict(metadata=dict(uid=c[key+'UID'], namespace=c['namespace'], labels={'fugue.io/edge-group-id':c['group']}), spec=dict(nodeName=node), status=dict(phase='Running', podIP='10.0.0.1', containerStatuses=[dict(name=n, containerID=key+'-'+n, ready=True, restartCount=0, state=dict(running=dict(startedAt='time'))) for n in names]))
        class Fake:
            def __init__(self, fault):
                self.config=c
                self.fault=fault
                self.events=[]
                self.pods={c[key]:pod(key, node, names) for key,node,names in (('worker',c['node'],['edge','caddy']),('referenceWorker','ref',['edge','caddy']), ('front',c['node'],['edge-front']),('referenceFront','ref',['edge-front']))}
            def snapshot(self):
                return ({'metadata':{'resourceVersion':'5'}}, target, prev, canonical(prev), self.pods[c['worker']], self.pods[c['referenceWorker']])
            def get(self, kind, key):
                if kind=='node': return {'metadata':{'uid':c['nodeUID']}}
                p=copy.deepcopy(self.pods[key])
                if self.fault=='restart' and self.events.count('prepare') and key==c['referenceFront']:
                    p['status']['containerStatuses'][0]['restartCount']+=1
                return p
            def health(self, name, *args):
                if name==c['worker']:
                    return dict(healthy=True,status='ok',bundle_version='v',caddy_applied_version='v', edge_group_id=c['group'],bundle_valid_until=(now()+dt.timedelta(seconds=120)).isoformat())
                st=prev if name==c['front'] else target
                return dict(st,status='ok',route_authority='edge-control',activation_generation=st['generation'])
            @contextlib.contextmanager
            def leases(self):
                self.events.append('lock')
                try: yield ['component','group']
                finally: self.events.append('unlock')
            def require_inactive_idle(self, w, previous, slot):
                self.events.append('idle')
                if self.fault=='busy': raise ValueError('busy')
            def renew_leases(self, held):
                if held!=['component','group']: raise AssertionError('wrong leases')
                self.events.append('renew')
            def prepare(self, previous, t):
                self.events.append('prepare')
                start=now()-dt.timedelta(seconds=120 if self.fault=='expired' else 1)
                return dict(schema='edge-worker-publication-preparation/v1',previous=previous, target_slot='a' if self.fault=='slot' else t['active_slot'], bundle_generation=t['bundle_generation'],worker_source_commit=t['worker_source_commit'], worker_image_digest=t['worker_image_digest'],created_at=start.isoformat(), expires_at=(start+dt.timedelta(seconds=90)).isoformat())
        for fault in ('', 'preview', 'busy', 'expired', 'slot', 'restart', 'route'):
            f=Fake(fault)
            receipts=[]
            with self.subTest(fault=fault), patch('scripts.reconcile_edge_member.Recovery', return_value=f), \
                    patch('scripts.reconcile_edge_member.verify_pair', return_value=['signed-route'], side_effect=ValueError('wrong route') if fault=='route' else None):
                if fault not in ('', 'preview'):
                    with self.assertRaises(ValueError):
                        reconcile(c, True, lambda r:receipts.append(copy.deepcopy(r)))
                    self.assertFalse(any(r['prepared'] for r in receipts))
                else:
                    outcome=reconcile(c,fault!='preview',lambda r:receipts.append(copy.deepcopy(r)))
                    self.assertEqual(outcome['prepared'], not fault)
                self.assertTrue(all(not r['activated'] and not r['authorizes_traffic'] for r in receipts))
                self.assertEqual(f.events.count('prepare'), 0 if fault in ('preview','busy') else 1)
                if fault=='preview': self.assertEqual(f.events,[])
                else: self.assertEqual(f.events[-1],'unlock')

    def test_member_writers_do_not_enter_after_repair_lease_expiry(self):
        c, _, _, _ = fixture()
        for blocker in ('prepared', 'activated', 'retained', 'unreadable', ''):
            with self.subTest(blocker=blocker):
                recovery = Recovery(c)
                patched = []
                reads = []

                def get(kind, name):
                    self.assertEqual(kind, 'lease')
                    return {'metadata': {'uid': name + '-uid', 'resourceVersion': '1'}, 'spec': {'leaseDurationSeconds': 120}}

                def kube(*args):
                    if args[2:4] == ('get', 'configmap'):
                        self.assertEqual(len(patched), 2, 'fence check must happen under both locks')
                        phase = "retained" if args[4].startswith("fugue-node-worker-retained-") else next(
                            phase for phase in ('prepared', 'activated') if args[4] == 'fugue-authority-transition-' + phase + '-' + c['group'])
                        self.assertIn('--ignore-not-found', args)
                        reads.append(phase)
                        if blocker == 'unreadable':
                            raise subprocess.CalledProcessError(1, 'kubectl')
                        return 'configmap/' + args[4] if blocker == phase else ''
                    self.assertEqual(args[2:4], ('patch', 'lease'))
                    operations = json.loads(args[args.index('-p') + 1])
                    name = args[4]
                    patched.append((name, operations[-1]['path']))
                    return json.dumps({'metadata': {'name': name, 'uid': name + '-uid', 'resourceVersion': '2'}})

                with patch.object(recovery, 'get', side_effect=get), patch.object(recovery, 'kube', side_effect=kube):
                    if blocker:
                        with self.assertRaises((ValueError, subprocess.CalledProcessError)):
                            with recovery.leases():
                                self.fail('membership write was not blocked')
                    else:
                        with recovery.leases():
                            self.assertEqual(reads, ['prepared', 'activated', 'retained'])
                self.assertEqual([operation for _, operation in patched], ['/spec', '/spec', '/spec/holderIdentity', '/spec/holderIdentity'])
                self.assertEqual([name for name, _ in patched[:2]], [name for name, _ in reversed(patched[2:])])

    def test_read_only_serving_front_cannot_be_the_activation_writer(self):
        c, _, _, _ = fixture()
        mount = dict(name='state', mountPath='/var/lib/fugue-edge-front')
        pod = dict(spec=dict(containers=[dict(name='edge-front', volumeMounts=[mount])], volumes=[dict(name='state', hostPath={'path': '/var/lib/group/front'})]))
        require_activation_writer(pod, c['activationPath'])
        for field, value in [('readOnly', True), ('subPath', 'other'), ('name', 'unknown')]:
            with self.assertRaisesRegex(ValueError, 'writable host activation'):
                require_activation_writer(dict(spec=dict(pod['spec'], containers=[dict(name='edge-front', volumeMounts=[dict(mount, **{field: value})])])), c['activationPath'])

    def test_publication_requires_stable_applied_version(self):
        c, _, _, _ = fixture()
        recovery = Recovery(c)
        health = dict(healthy=True, status='ok', bundle_version='v', caddy_applied_version='v',
                      edge_group_id=c['group'], publication_sequence=3,
                      bundle_valid_until=(now()+dt.timedelta(seconds=120)).isoformat())
        bundle = dict(version='v', valid_until=health['bundle_valid_until'], routes=[{'hostname': 'example.org'}],
                      issuer='fugue-edge-control', edge_group_id=c['group'], signature='test-signature',
                      traffic_release={'route_artifact_digest': 'sha256:' + 'a'*64})
        with patch.object(recovery, 'health', side_effect=[bundle, health, bundle, health, bundle]):
            self.assertEqual(verify_pair(recovery, health)['bundle_version'], 'v')
        for other in (dict(bundle, traffic_release=None), dict(bundle, routes=[]), dict(bundle, version='old'),
                      dict(bundle, issuer='other'), dict(bundle, edge_group_id='other'),
                      dict(bundle, signature='', signatures=[{}]),
                      dict(bundle, traffic_release={'route_artifact_digest': 'sha256:' + 'b'*64})):
            with patch.object(recovery, 'health', side_effect=[bundle, health, other]), self.assertRaises(ValueError):
                verify_pair(recovery, health)
        for sequence in (None, 0, -1, True, '3'):
            invalid = dict(health, publication_sequence=sequence)
            with patch.object(recovery, 'health', return_value=invalid), self.assertRaisesRegex(ValueError, 'sequence'):
                verify_pair(recovery, invalid)
        for changed in (dict(health, stale_cache=True), dict(health, publication_sequence=4),
                        dict(health, caddy_applied_version='old'), dict(health, edge_group_id='other')):
            with patch.object(recovery, 'health', side_effect=[bundle, changed]), self.assertRaises(ValueError):
                verify_pair(recovery, health)
        c['retainedPrevious'] = True
        with patch.object(recovery, 'health', return_value=bundle), self.assertRaisesRegex(ValueError, 'Missing serving'):
            verify_pair(recovery, health)
        with patch.object(recovery, 'health', side_effect=[bundle, health, bundle, health, bundle]) as read:
            verify_pair(recovery, health, 'serving-worker')
            read.assert_any_call('serving-worker', path='edge/bundle')
        changed = dict(bundle, routes=[{'hostname': 'other.example.org'}])
        with patch.object(recovery, 'health', side_effect=[bundle, health, changed]), self.assertRaisesRegex(ValueError, 'routes or traffic'):
            verify_pair(recovery, health, 'serving-worker')

    def test_check_requires_full_idle_front_inventory(self):
        require_idle_front({'count': 1, 'active': [{'slot': 'b'}]}, 'a')
        for inputs in [{'count': 1, 'active': [{'slot': 'a'}]}, {'count': 1, 'active': []}, {'count': True, 'active': [{'slot': 'b'}]}, {'count': 1, 'active': [{'slot': ''}]}]:
            with self.assertRaises(ValueError):
                require_idle_front(inputs, 'a')

    def test_retained_previous_stage_binds_both_current_and_retained_authorities(self):
        c, authority, current, old = fixture()
        authority.update(currentRecordDigest='sha256:'+'c'*64, previousRecordDigest='sha256:'+'d'*64)
        mapping={'generation':'FrontGeneration','active_slot':'WorkerSlot','worker_source_commit':'WorkerSourceSha','worker_image_digest':'WorkerImageDigest','bundle_generation':'BundleGeneration'}
        retained=dict(current, generation=9, active_slot='a', worker_source_commit='e'*40, worker_image_digest='sha256:'+'e'*64)
        for key,suffix in mapping.items():authority['previous'+suffix]=retained[key]
        old=dict(old, generation=7, active_slot='b')
        c.update(authorityRecord=authority['currentRecordDigest'], previousState=old, retainedPrevious=True, workerPort=18443)
        source=retained_source(authority,current)
        validate(c,authority,source,old)
        for mutation in [lambda a:a.update(previousRecordDigest=''), lambda a:a.update(previousWorkerSlot='b'), lambda a:a.update(currentWorkerSourceSha='f'*40)]:
            changed=copy.deepcopy(authority);mutation(changed)
            with self.assertRaises((ValueError,KeyError)):
                candidate=retained_source(changed,current)
                validate(c,changed,candidate,old)

    def test_inactive_refresh_rejects_active_foreign_or_uncommitted_replacements(self):
        args = inactive_fixture()
        self.assertTrue(validate_inactive_refresh(*args))
        for mutation in [lambda a:a[4].update(active_slot='b'), lambda a:a[1]['metadata'].update(uid='replacement'),
                         lambda a:a[2]['metadata'].update(uid='replacement'), lambda a:a[2]['spec'].update(unschedulable=True),
                         lambda a:a[1]['spec']['updateStrategy'].update(type='RollingUpdate'),
                         lambda a:a[1]['spec']['template']['spec']['containers'][0].update(image='registry.example.test/worker@sha256:'+'f'*64),
                         lambda a:a[1]['spec']['template']['spec']['nodeSelector'].update(role='other'),
                         lambda a:a[5]['metadata']['ownerReferences'][0].update(uid='foreign'),
                         lambda a:a[5]['status']['containerStatuses'][0].update(imageID='unverified'),
                         lambda a:a[6]['metadata']['annotations'].update({'fugue.pro/source-commit':'f'*40})]:
            changed = copy.deepcopy(args)
            mutation(changed)
            with self.assertRaises(ValueError):
                validate_inactive_refresh(*changed)

    def test_inactive_refresh_deletes_only_declared_uid_and_reuses_replacement(self):
        c, ds, node, target, previous, old, reference = inactive_fixture()
        replacement = copy.deepcopy(reference)
        replacement['metadata'].update(name='worker-replacement', uid='replacement-uid')
        replacement['spec']['nodeName'] = c['node']
        owner = dict(metadata=dict(resourceVersion='1'))
        lease = dict(metadata=dict(name='release-lease', uid='lease-uid', resourceVersion='1'), spec=dict(renewTime=now().isoformat(), leaseDurationSeconds=120))
        class FakeRecovery(Recovery):
            def __init__(self):
                super().__init__(copy.deepcopy(c))
                self.deletes, self.renewed = [], False
                self.busy = True
            def get(self, kind, name):
                return {'daemonset':ds, 'node':node, 'lease':lease}[kind]
            def snapshot(self, allow_refresh=False):
                return owner, target, previous, 'original', replacement if self.deletes else old, reference
            def kube(self, *args, body=None):
                if args[0] == 'delete':
                    self.deletes.append((args, json.loads(body)))
                    return '{}'
                return json.dumps(dict(items=[replacement]))
            def renew_leases(self, held):
                self.renewed = True
            def require_inactive_idle(self, worker, previous, slot):
                if self.busy:
                    raise ValueError('open connections')
        recovery = FakeRecovery()
        with self.assertRaisesRegex(ValueError, 'open connections'):
            recovery.refresh_inactive_worker([lease], owner, target, previous, 'original', old, reference)
        self.assertEqual(recovery.deletes, [])
        recovery.busy = False
        recovery.refresh_inactive_worker([lease], owner, target, previous, 'original', old, reference)
        self.assertTrue(recovery.renewed)
        self.assertEqual(len(recovery.deletes), 1)
        command, body = recovery.deletes[0]
        self.assertEqual(command[2], '/api/v1/namespaces/system/pods/worker-returned')
        self.assertEqual(body['preconditions'], dict(uid='worker-uid', resourceVersion='1'))
        self.assertNotIn('gracePeriodSeconds', body)
        self.assertEqual(recovery.config['workerUID'], 'replacement-uid')
        recovery.refresh_inactive_worker([lease], owner, target, previous, 'original', replacement, reference)
        self.assertEqual(len(recovery.deletes), 1)
        # A fresh process can discover the previously verified committed Pod.
        recovery.config.update(worker=c['worker'], workerUID=c['workerUID'])
        self.assertEqual(recovery.current_worker(target)['metadata']['uid'], 'replacement-uid')

    def test_recovery_requires_exact_committed_authority_and_predecessor(self):
        args=fixture()
        validate(*args)
        changed=list(copy.deepcopy(args));changed[3]=dict(changed[2],updated_at='2026-01-02T00:00:00Z');validate(*changed)
        for change in [lambda a:a[1].update(currentFrontGeneration=11), lambda a:a[3].update(generation=2), lambda a:a[2].update(worker_image_digest='sha256:'+'d'*64), lambda a:a[2].update(operation='initialize'), lambda a:a[0].update(workerPort=18443), lambda a:a[0].update(probes=[]), lambda a:a[0].update(arbitraryPath='/tmp/other')]:
            a=copy.deepcopy(fixture());change(a)
            with self.assertRaises(ValueError):validate(*a)

    def test_recreated_current_worker_can_reconcile_same_slot_and_committed_rollback(self):
        config, authority, state, previous = fixture()
        previous['active_slot'] = state['active_slot']
        config['previousState'] = copy.deepcopy(previous)
        state.update(operation='rollback', rollback_of_generation=9)
        validate(config, authority, state, previous)
        for generation in [state['generation'], state['generation'] + 1]:
            changed = dict(previous, generation=generation)
            config['previousState'] = changed
            with self.assertRaises(ValueError):
                validate(config, authority, state, changed)

    def test_atomic_replacement_keeps_backup_and_rejects_changed_local_state(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);state=root/'activation.json';prepared=root/'activation.json.prepared'
            original=canonical(fixture()[3])+'\n';target=canonical(fixture()[2])+'\n'
            state.write_text(original);prepared.write_text('{}\n')
            # macOS lacks the flock CLI; this shim uses the real kernel flock
            # on the inherited descriptor, matching the Linux command used in CI.
            if not shutil.which('flock'):
                lock=root/'flock';lock.write_text('#!/usr/bin/env python3\nimport fcntl,sys\nfcntl.flock(int(sys.argv[-1]),fcntl.LOCK_EX|fcntl.LOCK_NB)\n');lock.chmod(0o755)
            env=dict(os.environ,PATH=str(root)+os.pathsep+os.environ['PATH'])
            command=['sh','-ceu',ACTIVATION_CAS,'sh',str(state),digest(original),digest('{}\n'),base64.b64encode(target.encode()).decode()]
            done=subprocess.run(command,capture_output=True,text=True,env=env)
            self.assertEqual(done.returncode,0,done.stderr)
            self.assertEqual(state.read_text(),target)
            self.assertEqual(Path(str(state)+'.recovery-before-'+digest(original)).read_text(),original)
            again=subprocess.run(command,capture_output=True,text=True,env=env)
            self.assertNotEqual(again.returncode,0)
            self.assertEqual(state.read_text(),target)

    def test_same_slot_record_repair_needs_no_inactive_preparation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'activation.json'
            previous = dict(fixture()[3], active_slot='b')
            original, target = canonical(previous) + '\n', canonical(fixture()[2]) + '\n'
            state.write_text(original)
            if not shutil.which('flock'):
                lock = root / 'flock'
                lock.write_text('#!/usr/bin/env python3\nimport fcntl,sys\nfcntl.flock(int(sys.argv[-1]),fcntl.LOCK_EX|fcntl.LOCK_NB)\n')
                lock.chmod(0o755)
            env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ['PATH'])
            command = ['sh', '-ceu', ACTIVATION_CAS, 'sh', str(state), digest(original), '', base64.b64encode(target.encode()).decode()]
            done = subprocess.run(command, capture_output=True, text=True, env=env)
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertEqual(state.read_text(), target)
            self.assertEqual(Path(str(state) + '.recovery-before-' + digest(original)).read_text(), original)


if __name__=='__main__':unittest.main()
