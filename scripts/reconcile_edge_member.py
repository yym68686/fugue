#!/usr/bin/env python3
"""Catch up one returned Front to the already committed group authority.

This is a separately declared configuration recovery, not a new code release.
The selected worker must first prove the current signed publication. A returned
node may already run current code in its active slot after Pod recreation; in
that case only the stale activation record is reconciled, without a slot switch.
"""
import argparse
import base64
import contextlib
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import time

from scripts.observe_worker_standby import socket_counts
from scripts.retire_front_hostport import retained_worker_guard

STANDBY_ONLY = 'fugue.edge-member-standby-preparation/v1'

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


def digest(raw):
    return hashlib.sha256(raw.encode()).hexdigest()


def now():
    return dt.datetime.now(dt.timezone.utc)


def timestamp(value):
    return dt.datetime.fromisoformat(value.replace('Z', '+00:00'))


def validate(config, authority, source, previous):
    fields = {'schema', 'namespace', 'component', 'group', 'node', 'front', 'frontUID',
              'worker', 'workerUID', 'referenceFront', 'referenceFrontUID', 'referenceWorker',
              'referenceWorkerUID', 'authorityUID', 'authorityRecord', 'previousState',
              'activationPath', 'workerPort', 'probes'}
    prepare_only = config.get('schema') == STANDBY_ONLY
    if prepare_only:
        if set(config) != fields | {'nodeUID'} or not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', config['nodeUID']):
            raise ValueError('Standby preparation requires an exact node and forbids replacement or retained recovery')
    elif not fields <= set(config) or set(config)-fields-{'refreshInactiveWorker','retainedPrevious'} or config['schema'] != 'fugue.edge-member-recovery/v1':
        raise ValueError('Unsupported member recovery declaration')
    if 'retainedPrevious' in config and config['retainedPrevious'] is not True:
        raise ValueError('Retained recovery stage must be explicit')
    refresh = config.get('refreshInactiveWorker')
    if refresh is not None and (set(refresh) != {'daemonset', 'daemonsetUID', 'nodeUID'} or
            any(not isinstance(v, str) or not re.fullmatch(r'[a-zA-Z0-9-]{1,200}', v) for v in refresh.values())):
        raise ValueError('Inactive refresh requires exact workload and physical node identities')
    if config['activationPath'] != '/var/lib/fugue-edge-front/activation.json' or config['workerPort'] not in (18443, 28443):
        raise ValueError('Recovery must use the existing activation and worker slots')
    for key in ['namespace', 'component', 'group', 'node', 'front', 'worker', 'referenceFront', 'referenceWorker']:
        if not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,200}', config[key]):
            raise ValueError('Recovery identity is not canonical')
    if not isinstance(config['probes'], list) or not 2 <= len(config['probes']) <= 8:
        raise ValueError('At least two bounded route proofs are required')
    for probe in config['probes']:
        if set(probe) != {'host', 'path'} or not re.fullmatch(r'[a-z0-9.-]+', probe['host']) or not probe['path'].startswith('/') or any(c in probe['path'] for c in '\r\n?#'):
            raise ValueError('Invalid route proof target')
    if previous != config['previousState']:
        # Idempotent retry is admitted only when it is already the exact current
        # group state, ignoring the local execution timestamp.
        if without_time(previous) != without_time(source):
            raise ValueError('Member activation changed outside this recovery')
    mapping = {'edge_group_id': 'groupId', 'generation': 'currentFrontGeneration', 'active_slot': 'currentWorkerSlot',
               'worker_source_commit': 'currentWorkerSourceSha', 'worker_image_digest': 'currentWorkerImageDigest',
               'bundle_generation': 'currentBundleGeneration'}
    if config.get('retainedPrevious'):
        mapping = {k:v.replace('current','previous',1) if v.startswith('current') else v for k,v in mapping.items()}
        if not re.fullmatch(r'sha256:[a-f0-9]{64}', authority.get('previousRecordDigest','')) or authority['previousRecordDigest'] == authority['currentRecordDigest']:
            raise ValueError('Retained previous authority is unavailable')
    if authority.get('currentRecordDigest') != config['authorityRecord'] or authority.get('groupId') != config['group'] or any(source.get(k) != authority.get(v) for k, v in mapping.items()):
        raise ValueError('Reference Front is not the declared committed authority')
    if source.get('schema') != 'edge-front-group-activation/v1' or source.get('authority') != 'edge-control' or source.get('operation') not in ('promote', 'rollback'):
        raise ValueError('Only the exact committed activation can recover a member')
    if previous.get('edge_group_id') != config['group'] or previous.get('schema') != source['schema'] or previous.get('authority') != source['authority']:
        raise ValueError('Member belongs to another activation authority')
    if prepare_only:
        gen = authority['currentFrontGeneration']
        if (previous != config['previousState'] or source['operation'] != 'promote' or
                any(type(v) is not int for v in (gen, authority['previousFrontGeneration'], previous['generation'], previous.get('rollback_of_generation'))) or
                not 0 < gen < 2**64-1 or not 0 < authority['previousFrontGeneration'] < gen or
                not re.fullmatch(r'sha256:[0-9a-f]{64}', authority['previousRecordDigest']) or
                authority['previousRecordDigest'] == authority['currentRecordDigest'] or
                previous.get('operation') != 'rollback' or previous.get('rollback_of_generation') != gen or
                previous['generation'] != gen + 1 or previous['previous_slot'] != source['active_slot'] or
                previous['active_slot'] == source['active_slot'] or previous['active_slot'] != authority['previousWorkerSlot'] or
                previous['worker_source_commit'] != authority['previousWorkerSourceSha'] or
                previous['worker_image_digest'] != authority['previousWorkerImageDigest'] or
                previous['bundle_generation'] not in (authority['previousBundleGeneration'], authority['currentBundleGeneration'])):
            raise ValueError('Standby preparation requires the exact recorded one-step member rollback')
    elif without_time(previous) != without_time(source) and previous['generation'] >= source['generation']:
        raise ValueError('Recovery requires a strictly older member')
    if config['workerPort'] != {'a': 18443, 'b': 28443}[source['active_slot']]:
        raise ValueError('Worker listener does not match committed slot')


def without_time(value):
    return {k: v for k, v in value.items() if k != 'updated_at'}


def retained_source(authority, reference):
    mapping = {'edge_group_id':'groupId', 'generation':'currentFrontGeneration', 'active_slot':'currentWorkerSlot', 'worker_source_commit':'currentWorkerSourceSha', 'worker_image_digest':'currentWorkerImageDigest', 'bundle_generation':'currentBundleGeneration'}
    if any(reference.get(k) != authority.get(v) for k,v in mapping.items()):
        raise ValueError('Reference does not prove the current authority before retained recovery')
    source = dict(reference)
    for k,v in mapping.items():
        if v.startswith('current'): source[k] = authority.get(v.replace('current','previous',1))
    source.update(previous_slot=reference['active_slot'], operation='promote', reason='Recover through the retained previous authority')
    source.pop('rollback_of_generation', None)
    if source['active_slot'] not in ('a','b') or source['active_slot'] == reference['active_slot'] or not isinstance(source['generation'],int) or source['generation'] >= reference['generation']:
        raise ValueError('Retained previous authority cannot bridge this code slot')
    return source


def validate_worker(pod, config, target, reference=False):
    prefix = 'referenceWorker' if reference else 'worker'
    meta = pod['metadata']
    if meta['name'] != config[prefix] or meta['uid'] != config[prefix + 'UID'] or meta.get('deletionTimestamp') or meta['namespace'] != config['namespace']:
        raise ValueError('Worker identity changed')
    if not reference and pod['spec']['nodeName'] != config['node']:
        raise ValueError('Worker moved to another node')
    if meta.get('labels', {}).get('fugue.io/edge-group-id') != config['group'] or meta.get('labels', {}).get('fugue.io/edge-slot') != target['active_slot']:
        raise ValueError('Worker group or slot differs from committed authority')
    containers = [c for c in pod['spec']['containers'] if c['name'] == 'edge']
    statuses = [c for c in pod['status'].get('containerStatuses', []) if c['name'] == 'edge']
    if len(containers) != 1 or len(statuses) != 1 or not statuses[0].get('ready') or pod['status'].get('phase') != 'Running':
        raise ValueError('Worker process is not ready')
    if meta.get('annotations', {}).get('fugue.pro/source-commit') != target['worker_source_commit'] or not containers[0]['image'].endswith('@' + target['worker_image_digest']) or not statuses[0]['imageID'].endswith('@' + target['worker_image_digest']):
        raise ValueError('Worker executable differs from committed authority')
    for name in ['edge', 'caddy']:
        declared = [c for c in pod['spec']['containers'] if c['name'] == name]
        running = [c for c in pod['status'].get('containerStatuses', []) if c['name'] == name]
        if len(declared) != 1 or len(running) != 1 or not re.fullmatch(r'.+@sha256:[a-f0-9]{64}', declared[0]['image']) or not running[0].get('ready') or not running[0].get('state', {}).get('running') or running[0]['imageID'].removeprefix('docker-pullable://') != declared[0]['image']:
            raise ValueError('Worker runtime image is not the declared pinned executable')
    ports = [p for c in pod['spec']['containers'] if c['name'] == 'caddy' for p in c.get('ports', [])
             if p.get('name') == 'https-slot' and p.get('protocol') == 'TCP' and p.get('containerPort') == config['workerPort']]
    if len(ports) != 1:
        raise ValueError('Worker HTTPS socket differs from committed slot')
    return pod['status']['podIP']


def verified_worker_health(health, config):
    return (health.get('healthy') is True and health.get('status') == 'ok' and not health.get('candidate_bundle_loaded') and
            not health.get('stale_cache') and not health.get('max_stale_exceeded') and not health.get('caddy_last_error') and
            health.get('bundle_version') == health.get('caddy_applied_version') and
            health.get('edge_group_id') == config['group'] and timestamp(health['bundle_valid_until']) > now() + dt.timedelta(seconds=30))


def require_front_activation(health, state):
    expected = {'status': 'ok', 'route_authority': 'edge-control',
                'active_slot': state['active_slot'], 'activation_generation': state['generation']}
    expected.update({k: state[k] for k in ('bundle_generation', 'worker_source_commit', 'worker_image_digest')})
    if any(health.get(k) != v for k, v in expected.items()):
        raise ValueError('Ready Front differs from the pinned activation')


def require_activation_writer(pod, activation_path):
    """The serving Front can be a read-only observer of the host state."""
    spec = pod['spec']
    containers = [c for c in spec.get('containers', []) if c['name'] == 'edge-front']
    mounts = [m for c in containers for m in c.get('volumeMounts', [])
              if activation_path.startswith(m['mountPath'].rstrip('/') + '/')]
    volumes = [v for v in spec.get('volumes', []) if len(mounts) == 1 and v['name'] == mounts[0]['name']]
    if (len(containers) != 1 or len(mounts) != 1 or mounts[0].get('readOnly') or
            mounts[0].get('subPath') or mounts[0].get('subPathExpr') or len(volumes) != 1 or
            not volumes[0].get('hostPath', {}).get('path', '').startswith('/')):
        raise ValueError('Recovery requires the Front that owns the writable host activation mount')


def require_idle_front(connections, slot):
    active = connections.get('active')
    if not isinstance(active, list) or type(connections.get('count')) is not int or connections['count'] != len(active):
        raise ValueError('Front connection inventory is incomplete')
    if any(not isinstance(x, dict) or x.get('slot') not in ('a', 'b') for x in active):
        raise ValueError('Front connection slot is unknown')
    if any(x['slot'] == slot for x in active):
        raise ValueError('Inactive Worker retains open Front connections')


def validate_inactive_refresh(config, daemonset, node, source, previous, worker, reference):
    """Permit only normal replacement of one declared inactive OnDelete Pod.

    The shared template must already be the committed code running on the
    reference member. This cannot edit an image, a workload or an admission hold.
    """
    refresh = config['refreshInactiveWorker']
    meta, spec = daemonset['metadata'], daemonset['spec']
    template = spec['template']
    if (meta['name'] != refresh['daemonset'] or meta['uid'] != refresh['daemonsetUID'] or
            meta['namespace'] != config['namespace'] or meta.get('deletionTimestamp') or
            spec.get('updateStrategy', {}).get('type') != 'OnDelete' or
            node['metadata']['name'] != config['node'] or node['metadata']['uid'] != refresh['nodeUID'] or
            node['metadata'].get('deletionTimestamp') or node['spec'].get('unschedulable') or
            not spec['template']['spec'].get('nodeSelector') or
            any(node['metadata'].get('labels', {}).get(k) != v for k, v in spec['template']['spec']['nodeSelector'].items())):
        raise ValueError('Inactive refresh workload or schedulable node binding changed')
    if previous['active_slot'] == source['active_slot']:
        raise ValueError('An active Worker must never be replaced by member recovery')
    for pod in [worker, reference]:
        owners = [r for r in pod['metadata'].get('ownerReferences', []) if r.get('controller')]
        if len(owners) != 1 or owners[0].get('kind') != 'DaemonSet' or owners[0]['name'] != meta['name'] or owners[0]['uid'] != meta['uid']:
            raise ValueError('Worker does not belong to the declared shared workload')
    labels = template['metadata'].get('labels', {})
    if (labels.get('fugue.io/edge-slot') != source['active_slot'] or labels.get('fugue.io/edge-group-id') != config['group'] or
            template['metadata'].get('annotations', {}).get('fugue.pro/source-commit') != source['worker_source_commit']):
        raise ValueError('Inactive template does not bind the committed authority')
    for name in ['edge', 'caddy']:
        expected = [x['image'] for x in template['spec']['containers'] if x['name'] == name]
        proven = [x['image'] for x in reference['spec']['containers'] if x['name'] == name]
        if len(expected) != 1 or expected != proven or not re.fullmatch(r'.+@sha256:[a-f0-9]{64}', expected[0]):
            raise ValueError('Inactive template differs from the proven reference executable')
    validate_worker(reference, config, source, True)
    # Verify the old process too. A source mismatch alone is permitted here;
    # foreign ownership, an unready process or an unpinned image is not.
    edge = next(x for x in worker['spec']['containers'] if x['name'] == 'edge')
    old = dict(source, worker_source_commit=worker['metadata'].get('annotations', {}).get('fugue.pro/source-commit'),
               worker_image_digest=edge['image'].split('@')[-1])
    validate_worker(worker, config, old)
    return old['worker_source_commit'] != source['worker_source_commit'] or old['worker_image_digest'] != source['worker_image_digest']


# flock is the same inode/lock protocol used by the existing Go activation CAS.
# A backup and receipt are retained; rename never interrupts established TCP
# streams. The caller holds both release and authority Kubernetes leases.
ACTIVATION_CAS = r'''
set -eu
path=$1
expected=$2
prepared=$3
target=$4
exec 9>"$path.lock"
flock -n 9
test "$(sha256sum "$path" | cut -d ' ' -f 1)" = "$expected"
if [ -n "$prepared" ]; then
  test "$(sha256sum "$path.prepared" | cut -d ' ' -f 1)" = "$prepared"
fi
backup="$path.recovery-before-$expected"
if [ ! -e "$backup" ]; then cp -p "$path" "$backup"; fi
temporary=$(mktemp "$path.recovery.XXXXXX")
trap 'rm -f "$temporary"' EXIT
printf '%s' "$target" | base64 -d > "$temporary"
chmod 600 "$temporary"
sync "$temporary"
mv "$temporary" "$path"
sync "$path"
cat "$path"
'''


class Recovery:
    def __init__(self, config):
        self.config = config
        self.command = shlex.split(os.environ.get('KUBECTL', 'kubectl'))

    def kube(self, *args, body=None):
        return subprocess.check_output(self.command + list(args), input=body, text=True, timeout=20)

    def get(self, kind, name):
        return json.loads(self.kube('-n', self.config['namespace'], 'get', kind, name, '-o', 'json'))

    def require_settled_group(self):
        c = self.config
        guards = ['fugue-authority-transition-' + phase + '-' + c['group'] for phase in ('prepared', 'activated')]
        for name in [*guards, retained_worker_guard(c['group'], c['node'])]:
            # An empty success from a named --ignore-not-found GET proves
            # absence. API, authorization and transport failures still raise.
            if self.kube('-n', c['namespace'], 'get', 'configmap', name, '--ignore-not-found', '-o', 'name').strip():
                raise ValueError('Group authority has an unfinished transition or Front repair')

    def activation(self, pod):
        raw = self.kube('-n', self.config['namespace'], 'exec', pod, '-c', 'edge-front', '--', 'cat', self.config['activationPath'])
        return json.loads(raw), raw

    def health(self, pod, port=7832, path='healthz'):
        return json.loads(self.kube('get', '--raw', '/api/v1/namespaces/' + self.config['namespace'] + '/pods/' + pod + ':' + str(port) + '/proxy/' + path))

    def require_reference_front(self, owner, reference):
        c = self.config
        node = reference['spec']['nodeName']
        # The retained Worker pins the executable, not a live route publisher.
        # The committed reference Front reaches its currently serving sibling.
        front = self.get('pod', c['referenceFront'])
        if front['metadata']['uid'] != c['referenceFrontUID'] or front['metadata'].get('deletionTimestamp') or front['spec']['nodeName'] != node or node == c['node']:
            raise ValueError('Serving reference Front identity changed')
        current, _ = self.activation(c['referenceFront'])
        retained_source(json.loads(owner['data']['authority.json']), current)
        require_front_activation(self.health(c['referenceFront'], 7831, 'readyz'), current)
        slot = current['active_slot']
        selector = f"fugue.io/edge-group-id={c['group']},fugue.io/edge-slot={slot}"
        inventory = json.loads(self.kube('-n', c['namespace'], 'get', 'pods', '-l', selector,
                                         '--field-selector', 'spec.nodeName=' + node, '-o', 'json'))
        workers = [pod for pod in inventory['items'] if any(container['name'] == 'edge' for container in pod['spec']['containers'])]
        if inventory['metadata'].get('continue') or len(workers) != 1:
            raise ValueError('Serving reference Worker is ambiguous or absent')
        meta = workers[0]['metadata']
        serving = dict(c, referenceWorker=meta['name'], referenceWorkerUID=meta['uid'],
                       workerPort={'a': 18443, 'b': 28443}[slot])
        validate_worker(workers[0], serving, current, reference=True)
        return meta['name']

    def require_inactive_idle(self, worker, previous, slot):
        c = self.config
        inventory = json.loads(self.kube('-n', c['namespace'], 'get', 'pods', '--field-selector', 'spec.nodeName=' + c['node'], '-o', 'json'))
        if inventory.get('metadata', {}).get('continue'):
            raise ValueError('Front inventory is incomplete')
        fronts = [pod for pod in inventory['items'] if pod['status']['phase'] not in ('Succeeded', 'Failed') and
                  any(x['name'] == 'edge-front' for x in pod['spec']['containers'])]
        if not any(pod['metadata']['uid'] == c['frontUID'] for pod in fronts):
            raise ValueError('Declared Front is absent from connection inventory')
        for pod in fronts:
            meta = pod['metadata']
            if meta.get('deletionTimestamp') or pod['status']['phase'] != 'Running' or meta.get('labels', {}).get('fugue.io/edge-group-id') != c['group']:
                raise ValueError('Local Front identity is not stable')
            name = meta['name']
            require_front_activation(self.health(name, 7831, 'readyz'), previous)
            require_idle_front(self.health(name, 7831, 'edge/tcp-connections'), slot)
            if self.get('pod', name)['metadata']['uid'] != meta['uid']:
                raise ValueError('Front changed while observing open connections')
        ports = [p['containerPort'] for container in worker['spec']['containers'] if container['name'] == 'caddy'
                 for p in container.get('ports', []) if p.get('protocol') == 'TCP']
        if c['workerPort'] not in ports:
            raise ValueError('Inactive Worker serving listeners are unknown')
        raw = self.kube('-n', c['namespace'], 'exec', worker['metadata']['name'], '-c', 'caddy', '--',
                        'cat', '/proc/net/tcp', '/proc/net/tcp6')
        if socket_counts(raw, ports)['active'] != 0:
            raise ValueError('Inactive Worker still has live serving sockets')

    def current_worker(self, target):
        c = self.config
        if not c.get('refreshInactiveWorker'):
            return self.get('pod', c['worker'])
        inventory = json.loads(self.kube('-n', c['namespace'], 'get', 'pods', '--field-selector', 'spec.nodeName=' + c['node'], '-o', 'json'))
        if inventory.get('metadata', {}).get('continue'):
            raise ValueError('Replacement inventory is incomplete')
        candidates = [p for p in inventory['items'] if not p['metadata'].get('deletionTimestamp') and
                      any(r.get('controller') and r.get('kind') == 'DaemonSet' and r.get('name') == c['refreshInactiveWorker']['daemonset'] and
                          r.get('uid') == c['refreshInactiveWorker']['daemonsetUID'] for r in p['metadata'].get('ownerReferences', []))]
        if len(candidates) != 1:
            raise ValueError('Declared inactive Worker is missing or ambiguous')
        worker = candidates[0]
        if worker['metadata']['uid'] != c['workerUID']:
            binding = dict(c, worker=worker['metadata']['name'], workerUID=worker['metadata']['uid'])
            validate_worker(worker, binding, target)
            # A retry may observe the exact committed replacement from a
            # previous attempt. It may never delete that new process again.
            c.update(worker=binding['worker'], workerUID=binding['workerUID'])
        return worker

    def snapshot(self, allow_refresh=False):
        c = self.config
        owner = self.get('configmap', 'fugue-current-authority-' + c['group'])
        if owner['metadata']['uid'] != c['authorityUID'] or owner['metadata'].get('labels', {}).get('fugue.pro/authority-store') != 'true':
            raise ValueError('Group authority owner changed')
        authority = json.loads(owner['data']['authority.json'])
        source, _ = self.activation(c['referenceFront'])
        if c.get('retainedPrevious'):
            source = retained_source(authority, source)
        previous, raw = self.activation(c['front'])
        for key in ['front', 'referenceFront']:
            pod = self.get('pod', c[key])
            if pod['metadata']['uid'] != c[key + 'UID'] or pod['metadata'].get('deletionTimestamp') or (key == 'front' and pod['spec']['nodeName'] != c['node']):
                raise ValueError('Front identity changed')
            if key == 'front' and without_time(previous) != without_time(source):
                require_activation_writer(pod, c['activationPath'])
        validate(c, authority, source, previous)
        worker, reference = self.current_worker(source), self.get('pod', c['referenceWorker'])
        validate_worker(reference, c, source, True)
        try:
            validate_worker(worker, c, source)
        except ValueError:
            if not allow_refresh or not c.get('refreshInactiveWorker'):
                raise
            validate_inactive_refresh(c, self.get('daemonset', c['refreshInactiveWorker']['daemonset']), self.get('node', c['node']), source, previous, worker, reference)
        self.require_settled_group()
        return owner, source, previous, raw, worker, reference

    def refresh_inactive_worker(self, held, owner, target, previous, raw, worker, reference):
        c = self.config
        if not c.get('refreshInactiveWorker'):
            return
        try:
            validate_worker(worker, c, target)
            return
        except ValueError:
            pass
        daemonset = self.get('daemonset', c['refreshInactiveWorker']['daemonset'])
        if not validate_inactive_refresh(c, daemonset, self.get('node', c['node']), target, previous, worker, reference):
            return
        # Recheck authority, both physical identities and lease time before the
        # only destructive step. UID+resourceVersion preconditions prevent a
        # late retry from deleting a replacement Pod.
        observed = self.snapshot(allow_refresh=True)
        if observed[0]['metadata']['resourceVersion'] != owner['metadata']['resourceVersion'] or observed[1] != target or observed[3] != raw or observed[4]['metadata']['uid'] != worker['metadata']['uid']:
            raise ValueError('Authority changed before inactive replacement')
        self.require_inactive_idle(worker, previous, target['active_slot'])
        deadline = min(timestamp(x['spec']['renewTime']) + dt.timedelta(seconds=x['spec']['leaseDurationSeconds']) for x in held)
        if (deadline - now()).total_seconds() < 100:
            raise ValueError('Recovery leases lack the bounded inactive replacement budget')
        for lease in held:
            current = self.get('lease', lease['metadata']['name'])
            if current['metadata']['uid'] != lease['metadata']['uid'] or current['metadata']['resourceVersion'] != lease['metadata']['resourceVersion']:
                raise ValueError('Recovery lease changed before inactive replacement')
        meta = worker['metadata']
        self.kube('delete', '--raw', '/api/v1/namespaces/' + c['namespace'] + '/pods/' + meta['name'], '-f', '-',
                  body=canonical({'apiVersion': 'v1', 'kind': 'DeleteOptions', 'preconditions': {'uid': meta['uid'], 'resourceVersion': meta['resourceVersion']}}))
        stop = time.monotonic() + 75
        while time.monotonic() < stop:
            inventory = json.loads(self.kube('-n', c['namespace'], 'get', 'pods', '--field-selector', 'spec.nodeName=' + c['node'], '-o', 'json'))
            if inventory.get('metadata', {}).get('continue'):
                raise ValueError('Replacement inventory is incomplete')
            candidates = [p for p in inventory['items'] if not p['metadata'].get('deletionTimestamp') and
                          any(r.get('controller') and r.get('uid') == daemonset['metadata']['uid'] for r in p['metadata'].get('ownerReferences', []))]
            if len(candidates) > 1:
                raise ValueError('Inactive replacement is ambiguous')
            if candidates and candidates[0]['metadata']['uid'] != meta['uid']:
                candidate = candidates[0]
                binding = dict(c, worker=candidate['metadata']['name'], workerUID=candidate['metadata']['uid'])
                try:
                    validate_worker(candidate, binding, target)
                except ValueError:
                    time.sleep(2)
                    continue
                c.update(worker=binding['worker'], workerUID=binding['workerUID'])
                self.snapshot()  # Still the exact authority and predecessor.
                self.renew_leases(held)
                return
            time.sleep(2)
        raise ValueError('Inactive replacement did not converge; serving Front remains unchanged')

    def renew_leases(self, held):
        for i, lease in enumerate(held):
            current = self.get('lease', lease['metadata']['name'])
            if (current['metadata']['uid'] != lease['metadata']['uid'] or current['metadata']['resourceVersion'] != lease['metadata']['resourceVersion'] or
                    timestamp(current['spec']['renewTime']) + dt.timedelta(seconds=current['spec']['leaseDurationSeconds']) <= now()):
                raise ValueError('Recovery lease expired or changed during inactive replacement')
            patch = [{'op': 'test', 'path': '/metadata/uid', 'value': lease['metadata']['uid']},
                     {'op': 'test', 'path': '/metadata/resourceVersion', 'value': lease['metadata']['resourceVersion']},
                     {'op': 'replace', 'path': '/spec/renewTime', 'value': now().isoformat().replace('+00:00', 'Z')}]
            held[i] = json.loads(self.kube('-n', self.config['namespace'], 'patch', 'lease', lease['metadata']['name'], '--type=json', '-p', canonical(patch), '-o', 'json'))

    @contextlib.contextmanager
    def leases(self):
        held = []
        c = self.config
        holder = 'member-recovery:' + os.environ.get('GITHUB_RUN_ID', 'preview') + ':' + secrets.token_hex(8)
        try:
            for name in ['fugue-production-' + c['component'], 'fugue-authority-' + c['group']]:
                obj = self.get('lease', name)
                spec = obj['spec']
                if spec.get('holderIdentity') and timestamp(spec['renewTime']) + dt.timedelta(seconds=spec['leaseDurationSeconds']) > now():
                    raise ValueError('Another release owns the recovery lease')
                at = now().isoformat().replace('+00:00', 'Z')
                desired = dict(spec, holderIdentity=holder, acquireTime=at, renewTime=at)
                patch = [{'op': 'test', 'path': '/metadata/uid', 'value': obj['metadata']['uid']},
                         {'op': 'test', 'path': '/metadata/resourceVersion', 'value': obj['metadata']['resourceVersion']},
                         {'op': 'replace', 'path': '/spec', 'value': desired}]
                after = json.loads(self.kube('-n', c['namespace'], 'patch', 'lease', name, '--type=json', '-p', canonical(patch), '-o', 'json'))
                held.append(after)
            # Both the unattended participation job and ordinary member
            # recovery share this lock pair. A repair journal outlives it.
            self.require_settled_group()
            yield held
        finally:
            for obj in reversed(held):
                patch = [{'op': 'test', 'path': '/metadata/uid', 'value': obj['metadata']['uid']},
                         {'op': 'test', 'path': '/metadata/resourceVersion', 'value': obj['metadata']['resourceVersion']},
                         {'op': 'test', 'path': '/spec/holderIdentity', 'value': holder},
                         {'op': 'replace', 'path': '/spec/holderIdentity', 'value': ''}]
                self.kube('-n', c['namespace'], 'patch', 'lease', obj['metadata']['name'], '--type=json', '-p', canonical(patch))

    def prepare(self, previous, target):
        c = self.config
        return json.loads(self.kube('-n', c['namespace'], 'exec', c['front'], '-c', 'edge-front', '--',
            '/usr/local/bin/fugue-edge-front-cas', '--state-file', c['activationPath'], '--group', c['group'],
            '--expected-generation', str(previous['generation']), '--expected-slot', previous['active_slot'], '--target-slot', target['active_slot'],
            '--bundle-generation', target['bundle_generation'], '--worker-source-commit', target['worker_source_commit'],
            '--worker-image-digest', target['worker_image_digest'], '--operation', 'promote', '--reason', 'Recover returned member to committed authority', '--prepare-publication'))


def applied_routes(recovery, pod, health):
    bundle = recovery.health(pod, path='edge/bundle')
    # Worker verifies the signature with its local keyring before loading.
    # Bind this observation to that Worker's applied edge-control publication.
    if bundle.get('issuer') != 'fugue-edge-control' or bundle.get('edge_group_id') != recovery.config['group']:
        raise ValueError('Loaded route bundle has a different issuer or group')
    signatures = bundle.get('signatures') or []
    if not bundle.get('signature') and not any(isinstance(item, dict) and item.get('signature') for item in signatures):
        raise ValueError('Loaded route bundle lacks signature evidence')
    if bundle.get('version') != health['bundle_version'] or not bundle.get('valid_until') or timestamp(bundle['valid_until']) != timestamp(health['bundle_valid_until']):
        raise ValueError('Loaded bundle differs from applied Worker status')
    routes = bundle.get('routes')
    binding = bundle.get('traffic_release')
    if not routes or not isinstance(routes, list) or not isinstance(binding, dict) or not binding.get('route_artifact_digest'):
        raise ValueError('Missing routes or traffic release binding')
    return digest(canonical([routes, binding]))


def verify_pair(recovery, worker_health, serving_worker=None):
    config = recovery.config
    if not verified_worker_health(worker_health, config) or not worker_health.get('bundle_version'):
        raise ValueError('Worker publication is missing or stale')
    fields = ('bundle_version', 'publication_sequence', 'recovery_epoch')
    sequence = worker_health.get('publication_sequence')
    if type(sequence) is not int or sequence <= 0:
        raise ValueError('Worker publication sequence is missing or invalid')
    publication = {key: worker_health.get(key) for key in fields}
    routes = applied_routes(recovery, config['worker'], worker_health)
    if config.get('retainedPrevious') and not serving_worker:
        raise ValueError('Missing serving reference Worker')
    reference_name = serving_worker or config['referenceWorker']
    reference = recovery.health(reference_name)
    if not verified_worker_health(reference, config):
        raise ValueError('Reference Worker is unhealthy')
    if not config.get('retainedPrevious') and any(reference.get(k) != publication[k] for k in fields):
        raise ValueError('Reference and prepared Worker publications differ')
    if applied_routes(recovery, reference_name, reference) != routes:
        raise ValueError('Reference and prepared Worker routes or traffic bindings differ')
    current = recovery.health(config['worker'])
    if not verified_worker_health(current, config) or any(current.get(k) != publication[k] for k in fields):
        raise ValueError('Worker publication changed during preparation')
    if applied_routes(recovery, config['worker'], current) != routes:
        raise ValueError('Worker routes changed during preparation')
    publication['routes_digest'] = routes
    return publication


def prepare_only_standby(recovery, apply, save):
    """Use the existing preparation ABI; no activation writer or Pod replacement."""
    c = recovery.config
    def observe():
        owner, target, previous, raw, worker, reference = recovery.snapshot()
        n = recovery.get('node', c['node'])['metadata']
        if n['uid'] != c['nodeUID'] or n.get('deletionTimestamp'):
            raise ValueError('Standby preparation node changed')
        processes = []
        for pod, names in [(worker, ('edge', 'caddy')), (reference, ('edge', 'caddy'))]:
            for name in names:
                status, = [s for s in pod['status']['containerStatuses'] if s['name'] == name]
                processes.append((status['containerID'], status['state']['running']['startedAt'], status['restartCount']))
        for key, state, node in [('front', previous, c['node']), ('referenceFront', target, reference['spec']['nodeName'])]:
            p = recovery.get('pod', c[key])
            if (p['metadata']['uid'] != c[key+'UID'] or p['metadata'].get('deletionTimestamp') or
                    p['metadata']['namespace'] != c['namespace'] or
                    p['metadata'].get('labels', {}).get('fugue.io/edge-group-id') != c['group'] or
                    p['spec']['nodeName'] != node or (key=='referenceFront' and node==c['node'])):
                raise ValueError('Standby preparation Front identity changed')
            s, = [s for s in p['status']['containerStatuses'] if s['name']=='edge-front']
            if not s.get('ready') or p['status'].get('phase') != 'Running':
                raise ValueError('Standby preparation Front is not ready')
            processes.append((s['containerID'], s['state']['running']['startedAt'], s['restartCount']))
            require_front_activation(recovery.health(c[key], 7831, 'readyz'), state)
        if any(not cid or not started for cid, started, _ in processes) or len({p[0] for p in processes}) != len(processes):
            raise ValueError('Standby preparation process identities incomplete')
        return (owner['metadata']['resourceVersion'], target, raw, tuple(processes)), previous, worker, reference

    before, previous, worker, reference = observe()
    result = dict(mode='standby_preparation' if apply else 'standby_preview', node=c['node'],
                  node_uid=c['nodeUID'], worker_uid=c['workerUID'], front_uid=c['frontUID'],
                  authority_record=c['authorityRecord'], previous_generation=previous['generation'],
                  prepared=False, activated=False, authorizes_traffic=False)
    save(result)
    if not apply:
        return result
    with recovery.leases() as held:
        if observe()[0] != before:
            raise ValueError('Standby changed before locking')
        target = before[1]
        recovery.require_inactive_idle(worker, previous, target['active_slot'])
        if observe()[0] != before:
            raise ValueError('Standby changed during idle check')
        recovery.renew_leases(held)
        p = recovery.prepare(previous, target)
        until = timestamp(p['expires_at'])
        if (p.get('schema') != 'edge-worker-publication-preparation/v1' or p.get('previous') != previous or
                p.get('target_slot') != target['active_slot'] or p.get('worker_source_commit') != target['worker_source_commit'] or
                p.get('worker_image_digest') != target['worker_image_digest'] or p.get('bundle_generation') != target['bundle_generation'] or
                until-timestamp(p['created_at']) != dt.timedelta(seconds=90) or not timestamp(p['created_at']) <= now() < until):
            raise ValueError('Unexpected standby-only preparation receipt')
        deadline = min(time.monotonic()+55, time.monotonic()+(until-now()).total_seconds()-10)
        while time.monotonic() < deadline:
            health = recovery.health(c['worker'])
            if verified_worker_health(health, c):
                publication = verify_pair(recovery, health)
                if observe()[0] != before or now() >= until or time.monotonic() >= deadline:
                    raise ValueError('Standby changed or preparation expired during proof')
                recovery.renew_leases(held)
                result.update(prepared=True, expires_at=p['expires_at'], publication=publication)
                save(result)
                return result
            time.sleep(1)
        raise ValueError('Standby did not obtain the current signed route before expiry; activation unchanged')


def reconcile(config, apply=False, write_evidence=lambda value: None):
    recovery = Recovery(config)
    if config.get('schema') == STANDBY_ONLY:
        return prepare_only_standby(recovery, apply, write_evidence)
    owner, target, previous, raw, worker, reference = recovery.snapshot(allow_refresh=bool(config.get('refreshInactiveWorker')))
    evidence = {'mode': 'apply' if apply else 'preview', 'node': config['node'], 'previous': previous, 'target': target,
                'authority_uid': owner['metadata']['uid'], 'authority_record': config['authorityRecord'], 'activated': False}
    save = lambda: write_evidence(evidence)
    save()
    if apply and without_time(previous) == without_time(target):
        health = recovery.health(config['worker'])
        if not verified_worker_health(health, config):
            raise ValueError('Already recovered worker has not retained healthy authority')
        serving = recovery.require_reference_front(owner, reference) if config.get('retainedPrevious') else None
        evidence['publication'] = verify_pair(recovery, health, serving)
        evidence.update(activated=True, verified=True, already_applied=True)
        save()
    if apply and without_time(previous) != without_time(target):
        with recovery.leases() as held:
            owner, target, previous, raw, worker, reference = recovery.snapshot(allow_refresh=bool(config.get('refreshInactiveWorker')))
            recovery.refresh_inactive_worker(held, owner, target, previous, raw, worker, reference)
            owner, target, previous, raw, worker, reference = recovery.snapshot()
            # An active worker already obtains the current signed publication.
            # Preparation is exclusively an inactive-slot capability: never
            # fabricate an intermediate switch just to repair stale metadata.
            prepared = None
            if previous['active_slot'] != target['active_slot']:
                prepared = recovery.prepare(previous, target)
            deadline = time.monotonic() + 55
            if prepared:
                deadline = min(deadline, time.monotonic() + (timestamp(prepared['expires_at']) - now()).total_seconds() - 20)
            while True:
                health = recovery.health(config['worker'])
                if verified_worker_health(health, config):
                    try:
                        serving = recovery.require_reference_front(owner, reference) if config.get('retainedPrevious') else None
                        evidence['publication'] = verify_pair(recovery, health, serving)
                        break
                    except ValueError:
                        if time.monotonic() >= deadline:
                            raise
                if time.monotonic() >= deadline:
                    raise ValueError('Prepared worker did not obtain fresh current authority; Front remains unchanged')
                time.sleep(2)
            current_owner, current_target, current_previous, current_raw, _, _ = recovery.snapshot()
            if current_owner['metadata']['resourceVersion'] != owner['metadata']['resourceVersion'] or current_target != target or current_raw != raw:
                raise ValueError('Authority changed before activation')
            prep_raw = None
            if prepared:
                prep_raw = recovery.kube('-n', config['namespace'], 'exec', config['front'], '-c', 'edge-front', '--', 'cat', config['activationPath'] + '.prepared')
                if json.loads(prep_raw) != prepared or timestamp(prepared['expires_at']) <= now() + dt.timedelta(seconds=15):
                    raise ValueError('Publication preparation changed or expired')
            for lease in held:
                current = recovery.get('lease', lease['metadata']['name'])
                if current['metadata']['uid'] != lease['metadata']['uid'] or current['metadata']['resourceVersion'] != lease['metadata']['resourceVersion'] or timestamp(current['spec']['renewTime']) + dt.timedelta(seconds=current['spec']['leaseDurationSeconds']) <= now() + dt.timedelta(seconds=15):
                    raise ValueError('Recovery lease changed or lacks activation time budget')
            target = dict(target, updated_at=now().isoformat().replace('+00:00', 'Z'))
            evidence['target'] = target
            save()
            after = json.loads(recovery.kube('-n', config['namespace'], 'exec', config['front'], '-c', 'edge-front', '--', 'sh', '-ceu',
                ACTIVATION_CAS, 'sh', config['activationPath'], digest(raw), digest(prep_raw) if prep_raw is not None else '', base64.b64encode((canonical(target) + '\n').encode()).decode()))
            if after != target:
                raise ValueError('Activation result is indeterminate')
            evidence['activated'] = True
            save()
            health = recovery.health(config['front'], 7831)
            if health.get('active_slot') != target['active_slot'] or health.get('activation_generation') != target['generation'] or health.get('status') != 'ok':
                raise ValueError('Recovered Front health is not confirmed; retain current authority and evidence')
            front = recovery.get('pod', config['front'])
            if front['metadata']['uid'] != config['frontUID']:
                raise ValueError('Front process changed during recovery')
            require_front_activation(recovery.health(config['front'], 7831, 'readyz'), target)
            active_worker = recovery.get('pod', config['worker'])
            validate_worker(active_worker, config, target)
            active_health = recovery.health(config['worker'])
            if not verified_worker_health(active_health, config):
                raise ValueError('Activated Worker has not applied a fresh signed route publication')
            evidence['verified'] = True
            save()
    return evidence


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('config')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--evidence', required=True)
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    result = reconcile(config, args.apply, lambda value: Path(args.evidence).write_text(json.dumps(value, indent=2) + '\n'))
    print(canonical(result))


if __name__ == '__main__':
    main()
