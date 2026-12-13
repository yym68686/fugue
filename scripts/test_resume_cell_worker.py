import copy
import json
import unittest
from unittest.mock import patch

from scripts import resume_cell_worker as resume
from scripts.test_retire_edge_workloads import Cluster, sample_config


class ResumeWorkerTests(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster()
        self.previous = sample_config()
        self.worker = dict(deployment='candidate', deployment_uid='candidate-id', node='node-a', pvc='data',
                           service_account='isolated', container='edge')
        self.enrollment = dict(namespace='system', authority_cell_id='cell-test', worker=self.worker)
        pin = dict(cell='cell-test', revision='a'*40, imageDigest='sha256:'+'b'*64, receipt='sha256:'+'c'*64,
                   generation=3, uid='candidate-id', nodeUID='node-uid', pvcUID='data-uid', full={}, gray={})
        self.config = dict(self.previous, workloads=self.previous['workloads'][:1], generation=2, resume=pin)
        dep = self.cluster.workloads['candidate']
        dep['spec']['replicas'] = 0
        role = {'fugue.pro/authority-transition-role': 'isolated-candidate'}
        dep['metadata']['annotations'] = {**role, 'fugue.pro/production-config-sha': pin['revision'],
                                          'fugue.pro/artifact-receipt-digest': pin['receipt']}
        template = dep['spec']['template']
        template['metadata']['annotations'] = {**role, 'fugue.pro/source-commit': pin['revision']}
        template['spec'] = dict(serviceAccountName='isolated', automountServiceAccountToken=False,
            nodeSelector={'kubernetes.io/hostname': 'node-a'}, volumes=[{'persistentVolumeClaim': {'claimName': 'data'}}],
            containers=[dict(name='edge', image='example.invalid/edge@'+pin['imageDigest'],
                env=[dict(name='FUGUE_PLATFORM_ARTIFACT_SCOPE', value='authority-cell:cell-test')])])
        pin['specDigest'] = resume.retirement.digest(dep['spec'])
        self.node = dict(metadata=dict(uid='node-uid', labels={'kubernetes.io/hostname':'node-a'}))
        self.pvc = dict(metadata=dict(uid='data-uid', annotations=role), status=dict(phase='Bound'), spec=dict(accessModes=['ReadWriteOnce']))
        self.svc = dict(metadata=dict(name='candidate'), spec=dict(type='ClusterIP', selector=dict(slot='candidate'),
                        ports=[dict(port=7832, targetPort='health')]))
        self.cluster.resources['services'].append(self.svc)
        self.patches = []

    def kube(self, *args):
        if 'patch' in args:
            self.patches.append(json.loads(args[-1]))
            self.cluster.resources['pods'].append(dict(metadata=dict(name='new', uid='new-id'), spec=dict(serviceAccountName='isolated')))
            return '{}'
        if 'rollout' in args:
            return ''
        for kind, obj in [('node',self.node), ('pvc',self.pvc), ('service',self.svc)]:
            if kind in args:
                return json.dumps(obj)
        return self.cluster.kube(*args)

    def test_exact_resume_and_changed_preview(self):
        with patch.object(resume.cell, 'validate', return_value=self.enrollment), patch.object(resume.Path, 'read_text', return_value='{}'), \
             patch.object(resume, 'verify_publications'), patch.object(resume.cell, 'isolated_worker') as verify:
            plan = resume.run(self.config, self.previous, None, self.kube)
            self.assertFalse(plan['applied'])
            with self.assertRaisesRegex(ValueError, 'observation changed'):
                resume.run(self.config, self.previous, None, self.kube, dict(plan, before={}))
            self.assertFalse(self.patches)
            self.assertTrue(resume.run(self.config, self.previous, None, self.kube, plan)['applied'])
            self.assertEqual(self.patches, [[dict(op='test', path='/metadata/uid', value='candidate-id'),
                dict(op='test', path='/metadata/resourceVersion', value='10'), dict(op='test', path='/spec/replicas', value=0),
                dict(op='replace', path='/spec/replicas', value=1)]])
            verify.assert_called_once()
            self.assertEqual(verify.call_args.args[0]['worker']['instance_uid'], 'new-id')

    def test_resume_never_batches_other_changes(self):
        with patch.object(resume.cell, 'validate', return_value=self.enrollment), patch.object(resume.Path, 'read_text', return_value='{}'):
            with self.assertRaises(ValueError):
                resume.transition(self.previous, dict(self.config, protectedServices=['other']))
            with self.assertRaises(ValueError):
                resume.transition(self.previous, dict(self.config, workloads=self.previous['workloads']))
        with self.assertRaises(ValueError):
            resume.retirement.reconcile(self.config, '', apply=True, kube=self.kube)

    def test_rejects_changed_inputs_before_write(self):
        for change in ('node', 'pvc', 'external', 'active', 'mounted', 'revision', 'reader'):
            with self.subTest(change=change):
                c = copy.deepcopy(self.config)
                dep = self.cluster.workloads['candidate']
                with patch.dict(self.node['metadata']), patch.dict(self.pvc['metadata']), patch.dict(self.svc['spec']), \
                     patch.dict(dep['spec']), patch.dict(self.cluster.resources):
                    if change == 'node':
                        self.node['metadata']['uid'] = 'other'
                    if change == 'pvc':
                        self.pvc['metadata']['uid'] = 'other'
                    if change == 'external':
                        self.svc['spec']['externalIPs'] = ['192.0.2.1']
                    if change == 'active':
                        dep['spec']['replicas'] = 1
                    if change == 'mounted':
                        self.cluster.resources['pods'] = [dict(metadata={'uid':'other'}, spec={'volumes':dep['spec']['template']['spec']['volumes']})]
                    if change == 'revision':
                        c['resume']['revision'] = 'c'*40
                    if change == 'reader':
                        c['resume']['imageDigest'] = 'sha256:'+'d'*64
                    with self.assertRaises(ValueError):
                        resume.inspect(c, self.enrollment, self.kube)
        self.assertFalse(self.patches)

    def test_resume_requires_current_lanes_and_verified_baseline_for_one_executor(self):
        pin = self.config['resume']
        states = {}
        for channel in ('full', 'gray'):
            artifact = dict(id=channel, status='validated', scope_key='authority-cell:cell-test',
                            artifact_kind='release_set', content_hash='hash',
                            content=dict(consumer_topology=dict(authority_cell_id='cell-test',
                                         publication_role='cell-routes', edge_node_ids=['node-a'])))
            release = dict(id='release-'+channel, artifact_id=channel, status='active', release_channel=channel,
                           scope_key=artifact['scope_key'], artifact_kind='release_set', fencing_token=1,
                           released_by_id='platform-config-producer', released_by_type='bootstrap',
                           verification_state='verified' if channel == 'full' else 'serving_unverified')
            lkg = dict(artifact_id=channel, verified_by_release_id=release['id'], content_hash='hash',
                       verification_evidence_hash='evidence', expires_at='2099-01-01T00:00:00Z')
            states[channel] = dict(artifact=artifact, release=release, lkg=lkg)
            pin[channel] = resume.authority_identity(states[channel])

        def read(method, path):
            self.assertEqual(method, 'GET')
            return states[path.split('channel=')[1]]

        resume.verify_publications(read, pin, 'node-a')
        topology = states['gray']['artifact']['content']['consumer_topology']
        for target, change in [(states['full']['lkg'], dict(expires_at='2000-01-01T00:00:00Z')),
                               (states['full']['lkg'], dict(verification_evidence_hash='')),
                               (states['full']['release'], dict(verification_state='serving_unverified')),
                               (states['gray']['release'], dict(fencing_token=2)),
                               (topology, dict(edge_node_ids=['node-a','node-b'])),
                               (topology, dict(dns_node_ids=['dns']))]:
            with self.subTest(change=change), patch.dict(target, change), self.assertRaises(ValueError):
                resume.verify_publications(read, pin, 'node-a')
        with patch.object(resume.time, 'sleep'), patch.object(resume, 'selected', side_effect=resume.ArtifactTransportError) as calls:
            with self.assertRaises(resume.ArtifactTransportError):
                resume.verify_publications(read, pin, 'node-a')
            self.assertEqual(calls.call_count, 2)
