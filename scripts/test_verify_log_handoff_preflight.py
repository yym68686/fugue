import copy
import json
import unittest
from unittest.mock import patch

from scripts import verify_log_handoff_preflight as handoff


class HandoffPreflightTest(unittest.TestCase):
    def setUp(self):
        def read(name):
            return json.loads((handoff.ROOT / (name + '.json')).read_text())

        self.data, self.storage, self.canary, self.courier, self.standby = map(read, (
            'log-handoff-preflight', 'log-receiver-storage', 'log-receiver-canary',
            'log-courier-probe', 'log-receiver-standby',
        ))
        self.source, self.receiver = self.courier['source'], self.courier['receiver']
        self.resources = {}

        def bind(kind, name, uid, namespace=handoff.SYSTEM, **fields):
            obj = {'metadata': {'name': name, 'uid': uid, 'namespace': namespace}, **fields}
            self.resources[kind, name, namespace] = obj
            return obj

        revision = self.courier['sourceCommit']
        annotations = dict.fromkeys(('fugue.pro/source-commit', 'fugue.pro/oci-revision',
                                      'fugue.pro/production-config-sha'), revision)
        settings = {
            'CHECKPOINT_NAME': handoff.PARENT, 'CHECKPOINT_DIRECTORY': '/var/lib/fugue/log-checkpoints',
            'OTHER_NODES_VIA_API': 'true', 'SPOOL_DIRECTORY': '/var/lib/fugue/log-checkpoints/node-spool',
            'SPOOL_MAX_BYTES': '134217728', 'SPOOL_WRITE': 'true',
        }
        pod = {'nodeSelector': {'kubernetes.io/hostname': self.source['name']},
               'serviceAccountName': 'fugue-fugue-sa',
               'volumes': [{'name': 'log-checkpoints', 'persistentVolumeClaim': {'claimName': handoff.SOURCE_CLAIM}}],
               'containers': [{'name': 'telemetry-agent', 'image': self.courier['image'],
                               'env': [{'name': handoff.PREFIX + k, 'value': v} for k, v in settings.items()],
                               'volumeMounts': [{'name': 'log-checkpoints', 'mountPath': '/var/lib/fugue/log-checkpoints'}]}]}
        self.deployment = bind('deployment', handoff.DEPLOYMENT, self.data['deploymentUID'],
                               status=dict.fromkeys(('replicas', 'observedGeneration', 'updatedReplicas', 'readyReplicas'), 1),
                               spec={'replicas': 1, 'template': {'metadata': {'annotations': annotations}, 'spec': pod}})
        self.deployment['metadata'].update(generation=1, annotations=annotations.copy())
        self.source_lease = bind('lease', handoff.PARENT, self.data['sourceLeaseUID'],
                                 spec={'holderIdentity': 'a' * 32})
        self.source_lease['metadata']['annotations'] = {'fugue.pro/log-checkpoint-pointer': 'a:' + 'b' * 64}
        self.receiver_lease = bind('lease', self.storage['name'], self.data['receiverLeaseUID'],
                                   spec={'holderIdentity': ''})
        self.receiver_lease['metadata']['annotations'] = {'fugue.pro/log-receiver-node-uid': self.receiver['uid']}
        ns = bind('namespace', self.data['namespace'], 'namespace-id', None, status={'phase': 'Active'})
        ns['metadata']['labels'] = {'fugue.pro/log-receiver-canary': 'true',
                                    'pod-security.kubernetes.io/enforce': 'restricted'}
        for direction, identity in (('source', self.source), ('receiver', self.receiver)):
            node = bind('node', identity['name'], identity['uid'], None, spec={}, status={'conditions': [
                {'type': kind, 'status': value} for kind, value in
                (('Ready', 'True'), ('DiskPressure', 'False'), ('MemoryPressure', 'False'))]})
            node['metadata']['labels'] = {'kubernetes.io/hostname': identity['name'],
                                          'fugue.io/shared-pool': 'internal', 'fugue.io/node-mode': 'managed-owned'}
            name = handoff.SOURCE_CLAIM if direction == 'source' else self.storage['name']
            storage_class = 'fugue-release-origin-retain' if direction == 'source' else self.storage['storageClass']
            uid = self.data[direction + 'ClaimUID']
            common = {'accessModes': ['ReadWriteOnce'], 'storageClassName': storage_class}
            claim = bind('pvc', name, uid, spec={**common, 'volumeName': 'pvc-' + uid}, status={'phase': 'Bound'})
            volume = bind('pv', 'pvc-' + uid, self.data[direction + 'VolumeUID'], None, status={'phase': 'Bound'},
                          spec={**common, 'persistentVolumeReclaimPolicy': 'Retain', 'volumeMode': 'Filesystem',
                                'claimRef': {'name': name, 'namespace': handoff.SYSTEM, 'uid': uid}})
            if direction == 'source':
                volume['spec']['csi'] = {'driver': 'driver.longhorn.io'}
            else:
                claim['metadata']['annotations'] = {'fugue.pro/storage-node-uid': identity['uid']}
                volume['spec'].update(local={'path': '/var/lib/rancher/k3s/storage/test'}, nodeAffinity={'required': {
                    'nodeSelectorTerms': [{'matchExpressions': [
                        {'key': 'kubernetes.io/hostname', 'operator': 'In', 'values': [identity['name']]}]}]}})
                self.receiver_volume = volume

    def verify(self):
        with patch('builtins.print'):
            handoff.preflight(self.data, self.storage, self.canary, self.courier, self.standby,
                              lambda kind, name, ns=None: self.resources[kind, name, ns])

    def test_current_unselected_receiver_passes(self):
        self.verify()

    def test_rejects_replacement_or_another_authority(self):
        scenarios = (
            (self.source_lease['metadata'], 'uid', self.data['receiverLeaseUID']),
            (self.receiver_lease['spec'], 'holderIdentity', 'c' * 32),
            (self.receiver_lease['metadata']['annotations'], 'fugue.pro/log-cohort-format', 'v3-namespace-exclusive'),
            (self.receiver_volume['spec'], 'persistentVolumeReclaimPolicy', 'Delete'),
            (self.receiver_volume['spec'], 'nodeAffinity', {'required': {'nodeSelectorTerms': []}}),
            (self.deployment['status'], 'replicas', 2),
            (self.courier, 'sourceCommit', 'c' * 40),
            (self.data, 'namespace', 'fg-real-tenant'),
        )
        for obj, key, replacement in scenarios:
            with self.subTest(key=key):
                old = copy.deepcopy(obj.get(key))
                obj[key] = replacement
                try:
                    with self.assertRaises(ValueError):
                        self.verify()
                finally:
                    if old is None:
                        del obj[key]
                    else:
                        obj[key] = old

    def test_cannot_smuggle_an_activation_flag(self):
        self.data['activate'] = True
        with self.assertRaisesRegex(ValueError, 'invalid read-only'):
            self.verify()


if __name__ == '__main__':
    unittest.main()
