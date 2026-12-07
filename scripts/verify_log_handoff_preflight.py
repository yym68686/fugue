"""Read-only identity check for the one declared production log canary."""

import json
import re
import subprocess
import sys
from pathlib import Path


ROOT = Path('deploy/environments/production/observability')
SYSTEM = 'fugue-system'
PARENT = 'fugue-fugue-telemetry-agent-log-cursors'
DEPLOYMENT = 'fugue-fugue-telemetry-agent'
SOURCE_CLAIM = 'fugue-telemetry-log-checkpoints'
UUID = re.compile(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}')
NODE = re.compile(r'[a-z0-9](?:[a-z0-9.-]{0,61}[a-z0-9])?')
IMAGE = re.compile(r'ghcr\.io/yym68686/fugue-telemetry-agent@sha256:[0-9a-f]{64}')
PREFIX = 'FUGUE_TELEMETRY_LOG_'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def owned(obj, name, uid):
    meta = obj['metadata']
    return meta['name'] == name and meta['uid'] == uid and not meta.get('deletionTimestamp')


def declaration(data, storage, canary, courier, standby):
    expected = {'schema', 'namespace', 'deploymentUID', 'sourceLeaseUID', 'receiverLeaseUID',
                'sourceClaimUID', 'receiverClaimUID', 'sourceVolumeUID', 'receiverVolumeUID'}
    require(set(data) == expected and data['schema'] == 'fugue-log-handoff-preflight/v1',
            'invalid read-only handoff declaration')
    uids = [data[key] for key in expected if key.endswith('UID')]
    require(all(isinstance(uid, str) and UUID.fullmatch(uid) for uid in uids)
            and len(set(uids)) == len(uids), 'handoff resource identities must be distinct UIDs')
    receiver, namespace = storage['name'], data['namespace']
    source, destination = courier['source'], courier['receiver']
    require(re.fullmatch(r'fugue-telemetry-log-receiver-[a-z0-9-]{1,18}', receiver)
            and re.fullmatch(r'fg-fugue-log-receiver-canary-[0-9]{2}', namespace)
            and namespace == canary['namespace'] == standby['namespace']
            and receiver == canary['receiver'] == standby['receiver'], 'only the reserved synthetic namespace is allowed')
    require(all(NODE.fullmatch(n['name']) and UUID.fullmatch(n['uid']) for n in (source, destination))
            and source['name'] != destination['name'] and source['uid'] != destination['uid']
            and destination == {'name': storage['node'], 'uid': storage['nodeUID']},
            'courier and retained storage do not bind the same distinct nodes')
    require(courier['image'] == standby['image'] and IMAGE.fullmatch(courier['image'])
            and courier['sourceCommit'] == standby['sourceCommit']
            and re.fullmatch(r'[0-9a-f]{40}', courier['sourceCommit']), 'courier and standby do not bind the same image')


def check_deployment(deployment, data, courier):
    spec, status = deployment['spec'], deployment['status']
    template = spec['template']
    annotations = template['metadata']['annotations']
    release = courier['sourceCommit']
    require(owned(deployment, DEPLOYMENT, data['deploymentUID'])
            and deployment['metadata']['annotations']['fugue.pro/production-config-sha'] == release
            and status['observedGeneration'] == deployment['metadata']['generation']
            and spec['replicas'] == status['replicas'] == status['readyReplicas'] == status['updatedReplicas'] == 1
            and all(annotations.get('fugue.pro/' + key) == release
                    for key in ('source-commit', 'oci-revision', 'production-config-sha')),
            'serving telemetry deployment does not match the verified single replica')
    pod = template['spec']
    containers = pod['containers']
    require(len(containers) == 1 and containers[0]['name'] == 'telemetry-agent'
            and containers[0]['image'] == courier['image']
            and pod['nodeSelector']['kubernetes.io/hostname'] == courier['source']['name']
            and pod['serviceAccountName'] == 'fugue-fugue-sa', 'serving collector image, node, or service account changed')
    env = [item for item in containers[0]['env'] if item['name'].startswith(PREFIX)]
    settings = {item['name'][len(PREFIX):]: item.get('value') for item in env}
    require(len(env) == len(settings)
            and settings['CHECKPOINT_DIRECTORY'] == '/var/lib/fugue/log-checkpoints'
            and settings['CHECKPOINT_NAME'] == PARENT and settings['OTHER_NODES_VIA_API'] == 'true'
            and settings.get('CHECKPOINT_WRITE_MODE', 'disk') == 'disk'
            and settings['SPOOL_WRITE'] == 'true' and settings.get('SPOOL_DRAIN_ONLY', 'false') == 'false'
            and settings['SPOOL_DIRECTORY'] == '/var/lib/fugue/log-checkpoints/node-spool'
            and settings['SPOOL_MAX_BYTES'] == '134217728'
            and [item for item in pod['volumes'] if item['name'] == 'log-checkpoints']
            == [{'name': 'log-checkpoints', 'persistentVolumeClaim': {'claimName': SOURCE_CLAIM}}]
            and [item for item in containers[0]['volumeMounts'] if item['name'] == 'log-checkpoints']
            == [{'name': 'log-checkpoints', 'mountPath': '/var/lib/fugue/log-checkpoints'}],
            'serving collector is not writing its original persistent hybrid journal')


def check_leases(source, receiver, data, storage):
    source_annotations = source['metadata']['annotations']
    require(owned(source, PARENT, data['sourceLeaseUID'])
            and re.fullmatch(r'[0-9a-f]{32}', source['spec']['holderIdentity'])
            and set(source_annotations) == {'fugue.pro/log-checkpoint-pointer'}
            and re.fullmatch(r'[ab]:[0-9a-f]{64}', source_annotations['fugue.pro/log-checkpoint-pointer']),
            'incumbent authority is not the expected disk-only predecessor')
    require(owned(receiver, storage['name'], data['receiverLeaseUID'])
            and receiver['spec'] == {'holderIdentity': ''}
            and receiver['metadata']['annotations'] == {'fugue.pro/log-receiver-node-uid': storage['nodeUID']},
            'receiver is not an exact unused reservation')


def check_volume(claim, volume, name, claim_uid, volume_uid, storage_class, receiver_node=None):
    require(owned(claim, name, claim_uid) and claim['metadata']['namespace'] == SYSTEM
            and claim['status']['phase'] == 'Bound' and claim['spec']['accessModes'] == ['ReadWriteOnce']
            and claim['spec']['volumeName'] == 'pvc-' + claim_uid
            and claim['spec']['storageClassName'] == storage_class, 'retained claim identity or class changed')
    spec = volume['spec']
    ref = spec['claimRef']
    require(owned(volume, 'pvc-' + claim_uid, volume_uid) and volume['status']['phase'] == 'Bound'
            and spec['persistentVolumeReclaimPolicy'] == 'Retain' and spec['storageClassName'] == storage_class
            and spec['volumeMode'] == 'Filesystem' and spec['accessModes'] == ['ReadWriteOnce']
            and (ref['name'], ref['namespace'], ref['uid']) == (name, SYSTEM, claim_uid),
            'retained volume does not belong to the exact claim')
    if receiver_node is None:
        require(spec['csi']['driver'] == 'driver.longhorn.io', 'predecessor no longer uses Longhorn')
    else:
        require(claim['metadata']['annotations']['fugue.pro/storage-node-uid'] == receiver_node['uid']
                and not spec.get('hostPath') and spec['local']['path'].startswith('/var/lib/rancher/k3s/storage/')
                and spec['nodeAffinity']['required']['nodeSelectorTerms'] == [
                    {'matchExpressions': [{'key': 'kubernetes.io/hostname', 'operator': 'In',
                                           'values': [receiver_node['name']]}]}],
                'receiver volume does not retain exact node custody')


def check_node(node, identity):
    conditions = {item['type']: item['status'] for item in node['status']['conditions']}
    labels = node['metadata']['labels']
    require(owned(node, identity['name'], identity['uid']) and not node['spec'].get('unschedulable')
            and labels['kubernetes.io/hostname'] == identity['name']
            and labels['fugue.io/shared-pool'] == 'internal' and labels['fugue.io/node-mode'] == 'managed-owned'
            and conditions['Ready'] == 'True' and conditions['DiskPressure'] == conditions['MemoryPressure'] == 'False',
            'declared internal node is replaced or unhealthy')


def preflight(data, storage, canary, courier, standby, get):
    declaration(data, storage, canary, courier, standby)
    receiver = storage['name']
    check_deployment(get('deployment', DEPLOYMENT, SYSTEM), data, courier)
    check_leases(get('lease', PARENT, SYSTEM), get('lease', receiver, SYSTEM), data, storage)
    for name in ('source', 'receiver'):
        check_node(get('node', courier[name]['name']), courier[name])
        claim_uid, volume_uid = data[name + 'ClaimUID'], data[name + 'VolumeUID']
        claim_name = SOURCE_CLAIM if name == 'source' else receiver
        check_volume(get('pvc', claim_name, SYSTEM), get('pv', 'pvc-' + claim_uid), claim_name,
                     claim_uid, volume_uid, 'fugue-release-origin-retain' if name == 'source' else storage['storageClass'],
                     courier[name] if name == 'receiver' else None)
    namespace = get('namespace', data['namespace'])
    require(not namespace['metadata'].get('deletionTimestamp') and namespace['status']['phase'] == 'Active'
            and namespace['metadata']['labels']['fugue.pro/log-receiver-canary'] == 'true'
            and namespace['metadata']['labels']['pod-security.kubernetes.io/enforce'] == 'restricted',
            'synthetic namespace is not active and restricted')
    print('Verified exact production telemetry, exclusive unused receiver and retained node/volume identities; no authority changed.')


def kube_get(kind, name, namespace=None):
    command = ['kubectl', '--request-timeout=8s']
    if namespace is not None:
        command.extend(['-n', namespace])
    return json.loads(subprocess.check_output([*command, 'get', kind, name, '-o', 'json'], timeout=12))


if __name__ == '__main__':
    try:
        files = ('log-handoff-preflight', 'log-receiver-storage', 'log-receiver-canary',
                 'log-courier-probe', 'log-receiver-standby')
        preflight(*(json.loads((ROOT / (name + '.json')).read_text()) for name in files), get=kube_get)
    except (KeyError, TypeError, OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit('Log handoff preflight failed: ' + str(error))
