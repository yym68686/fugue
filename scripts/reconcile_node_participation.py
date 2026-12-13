"""Reconcile explicitly authorized intermittent members through normal CI.

This controller never changes placement, DNS, replica counts or group authority.
An explicitly declared cold start can repair an existing stopped Worker.
"""
import argparse
import base64
import contextlib
import copy
import datetime as dt
import json
from pathlib import Path
import re
import subprocess
import time
import urllib.parse

from scripts.configure_edge_release_hold import ANNOTATION, hold, validate_node, validate_reader, validate_retained_workload
from scripts.edge_node_participation import STATE, STATE_SCHEMA, items, node_ready, node_service, observe_handoff_participation, participation_owner, read_edge_node, require_isolated_service, serving_services, verified_dns_exclusion
from scripts.reconcile_edge_member import (ACTIVATION_CAS, Recovery, canonical, digest, now, timestamp, reconcile,
                                          require_activation_writer, require_front_activation, require_idle_front,
                                          validate_worker, verified_worker_health, without_time)
from scripts import run_node_worker_handoff as worker_driver


def release_facts(node, svc, at):
    """Keep authorization, verified membership, and passive traffic independent."""
    facts = dict.fromkeys(('worker_installed', 'front_selected', 'dns_eligible', 'dns_consumer_applied', 'business_success'))
    o = node.get('observation', {})
    intent = o.get('dns_admission_intent', {})
    if (not node.get('public_ipv4') or svc['spec'].get('externalIPs') != [node['public_ipv4']] or
            not intent.get('evaluated_at') or not dt.timedelta(0) <= at - timestamp(intent['evaluated_at']) <= dt.timedelta(minutes=10)):
        return facts
    if intent.get('state') == 'suspended':
        facts['dns_eligible'] = False
    elif intent.get('state') == 'allowed' and o.get('fresh_until') and timestamp(o['fresh_until']) > at:
        if all(type(o.get(k)) is bool for k in ('heartbeat_fresh', 'admission_allows_dns', 'eligible')):
            facts['dns_eligible'] = not node.get('draining') and o['heartbeat_fresh'] and o['admission_allows_dns'] and o['eligible']
    if verified_dns_exclusion(node, svc):
        facts['dns_consumer_applied'] = False
    elif intent.get('serving_evidence') == 'included_in_verified_full' and intent.get('state') == 'allowed':
        facts['dns_consumer_applied'] = True
    return facts


def validate(policy):
    if set(policy) != {'schema', 'generation', 'namespace', 'origin', 'readers', 'members'} or policy['schema'] != 'fugue.automatic-node-participation/v1' or type(policy['generation']) is not int or policy['generation'] < 1:
        raise ValueError('Exact automatic participation policy required')
    origin = urllib.parse.urlsplit(policy['origin'])
    if origin.scheme != 'https' or not origin.netloc or origin.username or origin.password or origin.path or origin.query or origin.fragment:
        raise ValueError('Credential-free HTTPS origin required')
    if not isinstance(policy['members'], list) or not 1 <= len(policy['members']) <= 16 or set(policy['readers']) != {'guardian', 'canary-prober'}:
        raise ValueError('Bounded members and both code-release readers required')
    seen = set()
    for m in policy['members']:
        required = {'node', 'node_uid', 'group', 'component', 'front', 'workers', 'reason', 'adopt_hold', 'stable_seconds', 'probes'}
        if not required <= m.keys() <= required | {'cold_start'} or set(m['workers']) != {'a', 'b'}:
            raise ValueError('Exact member identity and both Worker slots required')
        for name in [policy['namespace'], *policy['readers'].values(), m['node'], m['group'], m['component'], m['front'], *m['workers'].values()]:
            if not isinstance(name, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,200}', name):
                raise ValueError('Canonical Kubernetes identity required')
        if not re.fullmatch(r'[a-zA-Z0-9-]{1,100}', m['node_uid']) or m['node'] in seen or m['reason'] not in ('quota_exhausted', 'network_unavailable') or type(m['adopt_hold']) is not bool or type(m['stable_seconds']) is not int or not 120 <= m['stable_seconds'] <= 3600:
            raise ValueError('UID-bound automatic recovery intent required')
        if not isinstance(m['probes'], list) or not 2 <= len(m['probes']) <= 8:
            raise ValueError('At least two route probes required')
        for p in m['probes']:
            if set(p) != {'host', 'path'} or not re.fullmatch(r'[a-z0-9.-]{1,253}', p['host']) or not p['path'].startswith('/') or any(c in p['path'] for c in '\r\n?#'):
                raise ValueError('Bounded route probe required')
        if 'cold_start' in m:
            validate_cold_start(m['cold_start'], m['group'])
        seen.add(m['node'])
    return policy


def validate_cold_start(c, group):
    if set(c) != {'service_uid', 'front_uid', 'writer_uid', 'worker_daemonset_uid', 'authority_uid', 'authority_record',
                  'previous_activation', 'old_init_sha256', 'init_script'}:
        raise ValueError('Exact cold-start declaration required')
    if any(not re.fullmatch(r'[a-zA-Z0-9-]{1,100}', c[k])
           for k in ('service_uid', 'front_uid', 'writer_uid', 'worker_daemonset_uid', 'authority_uid')):
        raise ValueError('Cold start requires physical identities')
    if not re.fullmatch(r'sha256:[a-f0-9]{64}', c['authority_record']) or not re.fullmatch(r'[a-f0-9]{64}', c['old_init_sha256']):
        raise ValueError('Cold start requires exact authority and init predecessor digests')
    if not isinstance(c['init_script'], str) or not 1 <= len(c['init_script']) <= 8192 or digest(c['init_script']) == c['old_init_sha256']:
        raise ValueError('Cold start requires a different reviewed init command')
    a = c['previous_activation']
    required = {'schema', 'edge_group_id', 'generation', 'active_slot', 'bundle_generation',
                'worker_source_commit', 'worker_image_digest', 'authority', 'operation', 'reason', 'updated_at'}
    if (not required <= a.keys() <= required | {'previous_slot', 'rollback_of_generation'} or
            a['schema'] != 'edge-front-group-activation/v1' or a['edge_group_id'] != group or
            a['authority'] != 'edge-control' or a['operation'] not in ('initialize', 'promote', 'rollback') or
            type(a['generation']) is not int or not 0 < a['generation'] < 2**64 - 1 or a['active_slot'] not in ('a', 'b') or
            not re.fullmatch(r'[a-f0-9]{40}', a['worker_source_commit']) or
            not re.fullmatch(r'sha256:[a-f0-9]{64}', a['worker_image_digest']) or
            not re.fullmatch(r'[a-zA-Z0-9_.:-]{1,253}', a['bundle_generation'])):
        raise ValueError('Cold start requires the exact local predecessor activation')
    if timestamp(a['updated_at']).tzinfo is None:
        raise ValueError('Cold start predecessor timestamp lacks timezone')


def cold_target(c, authority):
    previous = c['previous_activation']
    if authority['groupId'] != previous['edge_group_id'] or authority['currentRecordDigest'] != c['authority_record']:
        raise ValueError('Cold-start group authority changed')
    target = dict(previous, generation=authority['currentFrontGeneration'], active_slot=authority['currentWorkerSlot'],
                  bundle_generation=authority['currentBundleGeneration'], worker_source_commit=authority['currentWorkerSourceSha'],
                  worker_image_digest=authority['currentWorkerImageDigest'])
    if (type(target['generation']) is not int or not 0 < target['generation'] < 2**64 - 1 or
            target['active_slot'] not in ('a', 'b') or not re.fullmatch(r'[a-f0-9]{40}', target['worker_source_commit']) or
            not re.fullmatch(r'sha256:[a-f0-9]{64}', target['worker_image_digest']) or
            not re.fullmatch(r'[a-zA-Z0-9_.:-]{1,253}', target['bundle_generation'])):
        raise ValueError('Cold-start committed activation identity is incomplete')
    if without_time(target) == without_time(previous):
        return target
    exact_rollback = (
        previous['operation'] == 'rollback' and previous.get('rollback_of_generation') == target['generation'] and
        previous['generation'] == target['generation'] + 1 and previous.get('previous_slot') == target['active_slot'] and
        previous['active_slot'] == authority.get('previousWorkerSlot') and
        previous['worker_source_commit'] == authority.get('previousWorkerSourceSha') and
        previous['worker_image_digest'] == authority.get('previousWorkerImageDigest') and
        previous['bundle_generation'] in (authority.get('previousBundleGeneration'), target['bundle_generation']))
    if previous['active_slot'] == target['active_slot'] or (previous['generation'] >= target['generation'] and not exact_rollback):
        raise ValueError('Cold start lacks an exact committed alternate slot or retained rollback')
    target.pop('rollback_of_generation', None)
    return dict(target, previous_slot=previous['active_slot'], operation='promote', reason='Recover cold member to committed authority')


def cold_init(spec):
    found = [(i, c) for i, c in enumerate(spec.get('initContainers', [])) if c['name'] == 'edge-workload-identity']
    if len(found) != 1 or found[0][1].get('command') != ['/bin/sh', '-ec'] or len(found[0][1].get('args', [])) != 1:
        raise ValueError('Cold-start identity init ABI changed')
    return found[0]


def stopped_in_init(pod):
    status = pod['status']
    init = [i for i in status.get('initContainerStatuses', []) if i['name'] == 'edge-workload-identity']
    containers = status.get('containerStatuses', [])
    return (len(init) == 1 and init[0].get('state', {}).get('waiting', {}).get('reason') == 'CrashLoopBackOff' and
            {c['name'] for c in containers} == {'edge', 'caddy'} and
            all(not c.get('ready') and c.get('state', {}).get('terminated', {}).get('finishedAt') for c in containers))


def activation_mount(spec, container, path):
    actor = worker_driver.one([c for c in spec['containers'] if c['name'] == container], container)
    mount = worker_driver.one([v for v in actor.get('volumeMounts', []) if v['mountPath'] == path.rsplit('/', 1)[0]],
                              'activation mount')
    volume = worker_driver.one([v for v in spec['volumes'] if v['name'] == mount['name']], 'activation volume')
    host = volume.get('hostPath', {}).get('path', '')
    if not host.startswith('/') or mount.get('subPath') or mount.get('subPathExpr'):
        raise ValueError('Cold-start activation mount is not a shared host directory')
    return host


def owned_pod(pods, workload, node):
    found = [p for p in pods if p['spec'].get('nodeName') == node and not p['metadata'].get('deletionTimestamp') and any(r.get('controller') and r.get('kind') == 'DaemonSet' and r.get('uid') == workload['metadata']['uid'] for r in p['metadata'].get('ownerReferences', []))]
    if len(found) != 1:
        raise ValueError('Physical workload Pod is missing or ambiguous')
    return found[0]


def recovery_since(node, since):
    ready = next(c for c in node['status']['conditions'] if c['type'] == 'Ready')
    return max(timestamp(since), timestamp(ready.get('lastTransitionTime', since)))


class Participant(Recovery):
    def __init__(self, policy, member):
        self.policy, self.member = policy, member
        super().__init__(dict(member, namespace=policy['namespace'], activationPath='/var/lib/fugue-edge-front/activation.json'))
        self.owner = participation_owner(member)

    def node(self):
        value = self.get('node', self.member['node'])
        m, c = value['metadata'], self.member
        if m['name'] != c['node'] or m['uid'] != c['node_uid'] or not m.get('resourceVersion') or m.get('deletionTimestamp') or m.get('labels', {}).get('fugue.io/edge-group-id') != c['group'] or m.get('labels', {}).get('fugue.io/role.edge') != 'true':
            raise ValueError('Automatic member physical identity changed')
        return value

    def inventory(self):
        value = json.loads(self.kube('-n', self.policy['namespace'], 'get', 'pods', '-l', 'fugue.io/edge-group-id='+self.member['group'], '-o', 'json'))
        if value.get('metadata', {}).get('continue') or len(value['items']) > 400:
            raise ValueError('Member Pod inventory is incomplete')
        return value['items']

    def readers(self):
        baseline = None
        for role, name in self.policy['readers'].items():
            d = self.get('deployment', name)
            containers = [c for c in d['spec']['template']['spec']['containers'] if any(e.get('name') == 'FUGUE_RELEASE_GUARDIAN_ROLE' and e.get('value') == role for e in c.get('env', []))]
            if len(containers) != 1:
                raise ValueError('Code-release reader ownership differs')
            selector = ','.join(k+'='+v for k, v in sorted(d['spec']['selector']['matchLabels'].items()))
            pods = json.loads(self.kube('-n', self.policy['namespace'], 'get', 'pods', '-l', selector, '-o', 'json'))
            r = dict(role=role, deployment=name, uid=d['metadata']['uid'], image=containers[0]['image'], revision=d['spec']['template']['metadata']['annotations']['fugue.pro/oci-revision'])
            found = validate_reader(r, d, pods, self.member['group'])
            if found is not None: baseline = found
        if baseline is None: raise ValueError('No declared group baseline')
        return baseline

    def transition_node(self, node, phase, since=None, remove_hold=False, completed_cold_start=None):
        annotations = copy.deepcopy(node['metadata'].get('annotations', {}))
        desired = dict(schema=STATE_SCHEMA, owner=self.owner, phase=phase, since=since or now().isoformat())
        completed = completed_cold_start or json.loads(annotations.get(STATE, '{}')).get('completed_cold_start')
        if completed is not None:
            desired['completed_cold_start'] = completed
        desired = canonical(desired)
        if annotations.get(STATE) == desired and not remove_hold:
            return node
        annotations[STATE] = desired
        if remove_hold:
            annotations.pop(ANNOTATION, None)
        else:
            annotations[ANNOTATION] = canonical(hold(self.config))
        patch = [{'op': 'test', 'path': '/metadata/uid', 'value': node['metadata']['uid']},
                 {'op': 'test', 'path': '/metadata/resourceVersion', 'value': node['metadata']['resourceVersion']},
                 {'op': 'add', 'path': '/metadata/annotations', 'value': annotations}]
        return json.loads(self.kube('patch', 'node', self.member['node'], '--type=json', '-p', canonical(patch), '-o', 'json'))

    def approved_network_recovery(self, not_before=None):
        node = read_edge_node(self.policy, self.member)
        if node.get('draining'):
            return False
        o = node.get('observation', {})
        intent = o.get('dns_admission_intent', {})
        # The existing signed serving policy owns capacity/route admission.
        # This read cannot remove its suspension or change any DNS publication.
        if not (o.get('heartbeat_fresh') is True and o.get('admission_allows_dns') is True and o.get('eligible') is True and
                intent.get('state') == 'allowed' and timestamp(o['fresh_until']) > now()):
            return False
        if intent.get('recovery_state') in ('recovering', 'ready') and intent.get('serving_evidence') == 'included_in_verified_full':
            evaluated = timestamp(intent['evaluated_at'])
            return (dt.timedelta(0) <= now()-evaluated <= dt.timedelta(minutes=10) and
                    (not_before is None or evaluated >= not_before))
        return (intent.get('recovery_state') != 'recovering' and intent.get('recovery_last_success_at') is not None and
                dt.timedelta(0) <= now()-timestamp(intent['recovery_last_success_at']) <= dt.timedelta(minutes=10) and
                (not_before is None or timestamp(intent['recovery_last_success_at']) >= not_before))

    def public_service(self):
        node = self.member['node']
        found = node_service(serving_services(self.policy['namespace']), node)
        if found is None:
            return None
        name, group = found['metadata']['name'], self.member['group']
        cluster = worker_driver.ActiveCluster(dict(namespace=self.policy['namespace'], node=node, group=group))
        address = found['spec']['externalIPs']
        if len(address) != 1:
            raise ValueError('Returned node has ambiguous public ingress')
        svc = cluster.read_service(dict(service=name, node=node, uid=found['metadata']['uid'],
                                        generation=int(found['metadata']['annotations']['transport.fugue.dev/generation']),
                                        address=address[0]))
        return cluster, svc

    def observe_handoff(self, release=None):
        node = self.node()
        public = self.public_service()
        if public is None:
            raise ValueError("No unambiguous node-local public Service to observe")
        _, svc = public
        observed = read_edge_node(self.policy, self.member)
        result = observe_handoff_participation(self.policy, self.member, node, svc, observed)
        if release:
            result['release'] = self.observe_release(public, observed, *release)
        current = self.public_service()
        node_now = self.node()
        if (current is None or current[1]["metadata"].get("resourceVersion") != svc["metadata"].get("resourceVersion")
                or current[1]["metadata"]["uid"] != svc["metadata"]["uid"]
                or node_now["metadata"].get("annotations", {}).get(ANNOTATION) != node["metadata"].get("annotations", {}).get(ANNOTATION)):
            raise ValueError("Member or public transport changed across handoff participation observations")
        return result

    def observe_release(self, public, observed, source, image):
        cluster, svc = public
        at = now()
        facts = release_facts(observed, svc, at)
        facts.update(revision=source, image_digest=image)
        try:
            workers = self.group_workers(cluster)
            installed = {}
            for pod in workers:
                if pod['metadata'].get('annotations', {}).get('fugue.pro/source-commit') != source:
                    continue
                if not any(c['name'] == 'edge' and c['image'].endswith('@' + image) for c in pod['spec']['containers']):
                    continue
                proc = worker_driver.pin_image(pod, 'edge', source, image)
                installed[pod['metadata']['uid']] = proc['started_at']
            facts['worker_installed'] = bool(installed)
            front, _ = cluster.service_front(svc, self.member['node'])
            identity = worker_driver.peer_serving_identity(cluster.ns, front)
            uid = worker_driver.peer_selected_worker(cluster, workers, identity)
            facts['front_selected'] = uid in installed
            facts['selected_revision'] = identity['worker_source_commit']
            intent = observed.get('observation', {}).get('dns_admission_intent', {})
            success = intent.get('recovery_last_success_at')
            if (uid in installed and success and intent.get('recovery_last_result') == 'passive_forward_verified'
                    and intent.get('recovery_state') == 'ready' and facts['dns_eligible'] is True):
                state, _ = self.activation(front['metadata']['name'])
                if (state['generation'] == identity['activation_generation'] and state['worker_source_commit'] == source
                        and state['worker_image_digest'] == image and state['active_slot'] == identity['active_slot']
                        and max(timestamp(installed[uid]), timestamp(state['updated_at'])) < timestamp(success) <= at):
                    facts.update(business_success=True, business_success_at=success)
        except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
            facts['unavailable'] = str(exc)[:512]
        return facts

    def recovery_phase(self, node, public, existing):
        if not node_ready(node):
            # The Kubernetes control plane is sufficient to establish this
            # release hold. Do not contact a disconnected Front or Worker.
            return 'offline'
        if public is None:
            return 'recovering' if existing is not None else 'active'
        _, svc = public
        value = read_edge_node(self.policy, self.member)
        observation = value.get('observation', {})
        intent = observation.get('dns_admission_intent', {})
        excluded = verified_dns_exclusion(value, svc) and intent.get('reason') == self.member['reason']
        state = json.loads(node['metadata'].get('annotations', {}).get(STATE, '{}'))
        if existing is None and not excluded and state.get('phase') != 'recovering':
            return 'active'
        # A signed exclusion lets an explicitly authorized cold start proceed
        # before the stopped Worker can produce a new heartbeat.
        fresh = observation.get('heartbeat_fresh') is True
        cold_allowed = existing is not None and self.pending_cold_start(node) and excluded and not value.get('draining')
        return 'recovering' if fresh or cold_allowed else 'offline'

    def pending_cold_start(self, node):
        declaration = self.member.get('cold_start')
        state = json.loads(node['metadata'].get('annotations', {}).get(STATE, '{}'))
        return declaration is not None and state.get('completed_cold_start') != digest(canonical(declaration))

    def cold_inventory(self, public):
        c, m = self.member['cold_start'], self.member
        cluster, svc = public
        if svc['metadata']['uid'] != c['service_uid']:
            raise ValueError('Cold-start public Service changed')
        selected = worker_driver.one(cluster.pods(svc['spec']['selector']), 'cold-start public Front')
        front_meta = selected['metadata']
        if (front_meta['uid'] != c['front_uid'] or selected['spec']['nodeName'] != m['node'] or
                front_meta.get('labels', {}).get('fugue.io/edge-group-id') != m['group']):
            raise ValueError('Cold-start public Front changed')
        front = worker_driver.process(selected, 'edge-front')
        state, raw = self.activation(front_meta['name'])
        owner = self.get('configmap', 'fugue-current-authority-' + m['group'])
        meta = owner['metadata']
        if (meta['uid'] != c['authority_uid'] or not meta.get('resourceVersion') or meta.get('deletionTimestamp') or
                meta.get('labels', {}).get('fugue.pro/authority-store') != 'true'):
            raise ValueError('Cold-start authority owner changed')
        target = cold_target(c, json.loads(owner['data']['authority.json']))
        if state != c['previous_activation'] and without_time(state) != without_time(target):
            raise ValueError('Cold-start Front activation changed')
        slot = target['active_slot']
        ds = self.get('daemonset', m['workers'][slot])
        validate_retained_workload(ds, m['group'])
        template = ds['spec']['template']
        if (ds['metadata']['uid'] != c['worker_daemonset_uid'] or not ds['metadata'].get('resourceVersion') or
                template['metadata']['labels'].get('fugue.io/edge-slot') != slot or
                template['metadata'].get('annotations', {}).get('fugue.pro/source-commit') != target['worker_source_commit']):
            raise ValueError('Cold-start Worker owner or release changed')
        index, init = cold_init(template['spec'])
        edge = worker_driver.one([x for x in template['spec']['containers'] if x['name'] == 'edge'], 'cold-start Edge image')
        if not edge['image'].endswith('@' + target['worker_image_digest']) or init['image'] != edge['image']:
            raise ValueError('Cold-start Worker executable differs from committed authority')
        pods = items(json.loads(self.kube('-n', self.policy['namespace'], 'get', 'pods',
                                         '--field-selector', 'spec.nodeName=' + m['node'], '-o', 'json')))
        worker = owned_pod(pods, ds, m['node'])
        writer = owned_pod(pods, self.get('daemonset', m['front']), m['node'])
        if writer['metadata']['uid'] != c['writer_uid']:
            raise ValueError('Cold-start activation writer is not the declared Front')
        path = self.config['activationPath']
        require_activation_writer(writer, path)
        mounts = [activation_mount(spec, container, path) for spec, container in
                  ((selected['spec'], 'edge-front'), (writer['spec'], 'edge-front'),
                   (template['spec'], 'edge'), (worker['spec'], 'edge'))]
        if len(set(mounts)) != 1:
            raise ValueError('Cold-start Fronts and Worker have different activation state')
        return dict(owner=owner, target=target, state=state, raw=raw, ds=ds, index=index, init=init, pods=pods,
                    selected=selected, front=front, worker=worker, service=svc, writer=writer,
                    writer_process=worker_driver.process(writer, 'edge-front'))

    def cold_fence(self, public, observed, annotations, since, *, isolated):
        node = self.node()
        ann = node['metadata'].get('annotations', {})
        if (not node_ready(node) or node['spec'].get('unschedulable') or
                ann.get(ANNOTATION) != annotations.get(ANNOTATION) or ann.get(STATE) != annotations.get(STATE) or
                recovery_since(node, json.loads(ann[STATE])['since']) != since):
            raise ValueError('Cold-start node or participation hold changed')
        current = self.public_service()
        if current is None or current[1] != public[1]:
            raise ValueError('Cold-start public transport changed')
        if isolated:
            value = read_edge_node(self.policy, self.member)
            intent = value.get('observation', {}).get('dns_admission_intent', {})
            if value.get('draining') or not verified_dns_exclusion(value, current[1]) or intent.get('reason') != self.member['reason']:
                raise ValueError('Cold start requires current signed DNS exclusion')
            require_isolated_service(self.config['namespace'], current[1], self.member['node'])
            for pod in observed['pods']:
                if pod['status']['phase'] in ('Failed', 'Succeeded') or not any(x['name'] == 'edge-front' for x in pod['spec']['containers']):
                    continue
                if pod['metadata'].get('deletionTimestamp') or pod['metadata'].get('labels', {}).get('fugue.io/edge-group-id') != self.member['group']:
                    raise ValueError('Cold-start Front connection inventory is ambiguous')
                name = pod['metadata']['name']
                sockets = self.health(name, 7831, 'edge/tcp-connections')
                for slot in ('a', 'b'):
                    require_idle_front(sockets, slot)
        return node

    def cold_worker_health(self, observed):
        worker, target = observed['worker'], observed['target']
        name = worker['metadata']['name']
        port = {'a':18443, 'b':28443}[target['active_slot']]
        binding = dict(self.config, worker=name, workerUID=worker['metadata']['uid'], workerPort=port)
        ip = validate_worker(worker, binding, target)
        health = self.health(name)
        if not verified_worker_health(health, binding):
            raise ValueError('Cold-start Worker has not applied the signed route publication')
        return ip, port, health['caddy_applied_version']

    def run_cold_start(self, public, annotations, since, apply):
        c = self.member['cold_start']
        result = {'node': self.member['node'], 'state': 'recovering', 'changed': False, 'cold_start': 'preview'}
        # Separate passes allow the existing DaemonSet controller to converge.
        # Repeated failures on the repaired template never cause repeated deletes.
        with (self.leases() if apply else contextlib.nullcontext([])) as held:
            observed = self.cold_inventory(public)
            ds, init, worker = observed['ds'], observed['init'], observed['worker']
            worker_init = cold_init(worker['spec'])[1]
            desired = [c['init_script']]
            changed = worker_init['args'] != desired
            state, target = observed['state'], observed['target']
            switch = without_time(state) != without_time(target)
            if changed or switch:
                self.cold_fence(public, observed, annotations, since, isolated=True)
            if switch:
                self.require_stopped_predecessor(observed)
            if changed:
                if (digest(worker_init['args'][0]) != c['old_init_sha256'] or not stopped_in_init(worker) or
                        (init['args'] != desired and digest(init['args'][0]) != c['old_init_sha256'])):
                    raise ValueError('Cold start requires the declared stopped init predecessor')
                status = ds.get('status', {})
                if (status.get('observedGeneration') != ds['metadata']['generation'] or
                        status.get('desiredNumberScheduled') != 1 or status.get('currentNumberScheduled') != 1 or
                        status.get('numberMisscheduled', 0) != 0):
                    raise ValueError('Cold start requires the DaemonSet to be scoped to this member')
                if not apply:
                    return dict(result, cold_start='replace_stopped_worker')
                self.renew_leases(held)
                if init['args'] != desired:
                    meta = ds['metadata']
                    path = '/spec/template/spec/initContainers/' + str(observed['index']) + '/args'
                    patch = [{'op':'test', 'path':'/metadata/uid', 'value':meta['uid']},
                             {'op':'test', 'path':'/metadata/resourceVersion', 'value':meta['resourceVersion']},
                             {'op':'replace', 'path':path, 'value':desired}]
                    self.kube('-n', self.config['namespace'], 'patch', 'daemonset', meta['name'], '--type=json', '-p', canonical(patch))
                    return dict(result, changed=True, cold_start='init_template_repaired')
                meta = worker['metadata']
                self.kube('delete', '--raw', '/api/v1/namespaces/' + self.config['namespace'] + '/pods/' + meta['name'], '-f', '-',
                          body=canonical({'apiVersion':'v1', 'kind':'DeleteOptions', 'preconditions':
                                          {'uid':meta['uid'], 'resourceVersion':meta['resourceVersion']}}))
                return dict(result, changed=True, cold_start='worker_replacement_requested')
            if switch:
                running = {s['name'] for s in worker['status'].get('containerStatuses', []) if s.get('state', {}).get('running')}
                if not {'edge', 'caddy'} <= running:
                    return dict(result, cold_start='waiting_for_worker_start')
                if not apply:
                    return dict(result, cold_start='verify_before_activation')
                self.activate_cold_worker(public, observed, annotations, since, held)
                return dict(result, changed=True, cold_start='front_activated')
            stamp = max(since, timestamp(state['updated_at']),
                        *(timestamp(worker_driver.process(worker, name)['started_at']) for name in ('edge', 'caddy')),
                        timestamp(observed['front']['started_at']))
            if not apply or not self.approved_network_recovery(stamp):
                return dict(result, cold_start='waiting_for_signed_recovery')
            selected, _ = public[0].service_front(public[1], self.config['node'])
            if selected['metadata']['uid'] != c['front_uid']:
                raise ValueError('Cold-start serving endpoint changed')
            require_front_activation(self.health(observed['selected']['metadata']['name'], 7831, 'readyz'), state)
            self.cold_worker_health(observed)
            self.check_cold_readback(public, observed)
            if not self.approved_network_recovery(stamp):
                raise ValueError('Cold-start recovery evidence changed before readmission')
            node = self.cold_fence(public, observed, annotations, since, isolated=False)
            public[0].service_front(public[1], self.config['node'])
            self.renew_leases(held)
            self.transition_node(node, 'active', remove_hold=True, completed_cold_start=digest(canonical(c)))
        return dict(result, state='active', changed=True, cold_start='verified')

    def require_stopped_predecessor(self, observed):
        slot = observed['state']['active_slot']
        for pod in observed['pods']:
            if (pod['status']['phase'] not in ('Failed', 'Succeeded') and
                    pod['metadata'].get('labels', {}).get('fugue.io/edge-slot') == slot and
                    any(c['name'] == 'caddy' for c in pod['spec']['containers']) and not stopped_in_init(pod)):
                raise ValueError('Cold-start predecessor may still be serving')

    def check_cold_readback(self, public, before):
        after = self.cold_inventory(public)
        for key in ('owner', 'raw', 'front', 'writer_process'):
            if before[key] != after[key]:
                raise ValueError('Cold-start authority or Front changed during verification')
        if (before['worker']['metadata']['uid'] != after['worker']['metadata']['uid'] or
                worker_driver.worker_process(before['worker']) != worker_driver.worker_process(after['worker']) or
                before['ds']['metadata']['resourceVersion'] != after['ds']['metadata']['resourceVersion']):
            raise ValueError('Cold-start Worker changed during verification')
        return after

    def activate_cold_worker(self, public, observed, annotations, since, held):
        state, target, writer = observed['state'], observed['target'], observed['writer']
        name = writer['metadata']['name']
        worker = observed['worker']['metadata']
        if self.activation(name)[1] != observed['raw']:
            raise ValueError('Cold-start activation writer read a different predecessor')
        self.config['front'] = name
        self.renew_leases(held)
        prepared = self.prepare(state, target)
        expires = timestamp(prepared['expires_at'])
        until = time.monotonic() + 30
        while True:
            # Re-read the Pod after it has had a chance to load preparation.
            observed['worker'] = self.get('pod', worker['name'])
            if observed['worker']['metadata']['uid'] != worker['uid']:
                raise ValueError('Cold-start Worker changed during publication preparation')
            try:
                self.cold_worker_health(observed)
                break
            except (ValueError, OSError, subprocess.SubprocessError):
                if time.monotonic() >= until:
                    raise
                time.sleep(2)
        current = self.check_cold_readback(public, observed)
        self.require_stopped_predecessor(current)
        self.cold_fence(public, current, annotations, since, isolated=True)
        preparation = self.kube('-n', self.config['namespace'], 'exec', name, '-c', 'edge-front',
                                '--', 'cat', self.config['activationPath'] + '.prepared')
        if (json.loads(preparation) != prepared or prepared.get('schema') != 'edge-worker-publication-preparation/v1' or
                prepared['previous'] != state or prepared['target_slot'] != target['active_slot'] or
                any(prepared[key] != target[key] for key in ('bundle_generation', 'worker_source_commit', 'worker_image_digest')) or
                expires <= now() + dt.timedelta(seconds=15)):
            raise ValueError('Cold-start publication preparation changed or expired')
        self.renew_leases(held)
        target = dict(target, updated_at=now().isoformat().replace('+00:00', 'Z'))
        payload = base64.b64encode((canonical(target) + '\n').encode()).decode()
        after = json.loads(self.kube('-n', self.config['namespace'], 'exec', name, '-c', 'edge-front', '--',
                                     'sh', '-ceu', ACTIVATION_CAS, 'sh', self.config['activationPath'],
                                     digest(observed['raw']), digest(preparation), payload))
        if after != target:
            raise ValueError('Cold-start activation result is indeterminate')

    def committed_cold_activation(self, state):
        declaration = self.member.get('cold_start')
        if not declaration or state.get('reason') != 'Recover cold member to committed authority':
            return False
        node = self.node()
        if self.pending_cold_start(node):
            return False
        owner = self.get('configmap', 'fugue-current-authority-' + self.member['group'])
        meta = owner['metadata']
        if meta['uid'] != declaration['authority_uid'] or meta.get('labels', {}).get('fugue.pro/authority-store') != 'true':
            raise ValueError('Cold-start authority ownership changed')
        authority = json.loads(owner['data']['authority.json'])
        if authority['currentRecordDigest'] != declaration['authority_record']:
            return False
        return without_time(state) == without_time(cold_target(declaration, authority))

    def node_local_snapshot(self, public):
        if public is None:
            return None
        cluster, svc = public
        group, node = self.member['group'], self.member['node']
        selected, endpoint = cluster.service_front(svc, node)
        state, _ = self.activation(selected['metadata']['name'])
        # Group-mode recovery can still use the existing mutable-inactive-slot
        # path. A node-local binding must never be reset to a group slot.
        reason = state.get('reason', '')
        journal = reason.startswith(('advance node Worker using journal ', 'advance fixed Worker using journal ',
                                     'restore node Worker using journal ', 'restore fixed Worker using journal '))
        if not journal and not self.committed_cold_activation(state):
            return None
        identity = worker_driver.peer_serving_identity(cluster.ns, selected)
        expected = {
            'active_slot': state['active_slot'], 'activation_generation': state['generation'],
            'bundle_generation': state['bundle_generation'], 'worker_source_commit': state['worker_source_commit'],
            'worker_image_digest': state['worker_image_digest'], 'route_authority': state['authority'],
        }
        if state.get('edge_group_id') != group or any(identity[k] != v for k, v in expected.items()):
            raise ValueError('Returned Front disagrees with the live activation')
        workers = self.group_workers(cluster)
        uid = worker_driver.peer_selected_worker(cluster, workers, identity)
        worker = next(p for p in workers if p['metadata']['uid'] == uid)
        return dict(activation=state, front=worker_driver.process(selected, 'edge-front'), worker_uid=uid,
                    worker=worker_driver.worker_process(worker), endpoint=endpoint, address=svc['spec']['externalIPs'][0])

    def group_workers(self, cluster):
        return [p for p in cluster.pods(node=self.member['node'])
                if p['metadata'].get('labels', {}).get('fugue.io/edge-group-id') == self.member['group']
                and {'edge', 'caddy'} <= {c['name'] for c in p['spec']['containers']}]

    def worker_release_eligible(self, node, service, observed):
        meta = node['metadata']
        annotations = meta.get('annotations', {})
        state = json.loads(annotations.get(STATE, '{}'))
        declaration = self.member.get('cold_start')
        observation = observed.get('observation', {})
        return (bool(declaration) and meta['uid'] == self.member['node_uid'] and
                meta['name'] == self.member['node'] and node_ready(node) and
                state.get('schema') == STATE_SCHEMA and state.get('owner') == self.owner and
                state.get('phase') == 'recovering' and
                state.get('completed_cold_start') == digest(canonical(declaration)) and
                self.member['reason'] in ('network_unavailable', 'quota_exhausted') and
                json.loads(annotations.get(ANNOTATION, 'null')) == hold(self.config) and
                not observed.get('draining') and observation.get('heartbeat_fresh') is True and
                verified_dns_exclusion(observed, service) and
                observation['dns_admission_intent'].get('reason') == self.member['reason'])

    def readmit_node_local(self, snapshot, annotations, existing, apply, since):
        node = self.member['node']
        result = {'node': node, 'state': 'recovering', 'changed': False}
        stamp = max(since, timestamp(snapshot['activation']['updated_at']))
        if not apply:
            return result
        if not self.approved_network_recovery(stamp):
            if existing is None or not self.member.get('cold_start'):
                return result
            with self.leases():
                self.require_settled_group()
                self.readers()
                public = self.public_service()
                if public is None or self.node_local_snapshot(public) != snapshot:
                    raise ValueError('Serving identity changed before Worker release')
                observed = read_edge_node(self.policy, self.member)
                current = self.node()
                a = current['metadata'].get('annotations', {})
                if (a.get(STATE) != annotations.get(STATE) or a.get(ANNOTATION) != existing or
                        not self.worker_release_eligible(current, public[1], observed)):
                    return result
                state = json.loads(a[STATE])
                if recovery_since(current, state['since']) != since:
                    return result
                # The release hold controls Worker rollout. DNS stays suspended
                # until the serving policy observes a real post-activation success.
                self.transition_node(current, 'recovering', since=state['since'], remove_hold=True)
                return dict(result, changed=True, worker_release='eligible')
        with self.leases():
            self.require_settled_group()
            self.readers()
            if self.node_local_snapshot(self.public_service()) != snapshot or not self.approved_network_recovery(stamp):
                raise ValueError('Node-local recovery evidence or serving process changed')
            current = self.node()
            a = current['metadata'].get('annotations', {})
            if (not node_ready(current) or a.get(STATE) != annotations.get(STATE) or a.get(ANNOTATION) != existing or
                    recovery_since(current, json.loads(a[STATE])['since']) != since):
                raise ValueError('Participation ownership changed before readmission')
            self.transition_node(current, 'active', remove_hold=True)
        return {'node': node, 'state': 'active', 'changed': True, 'code': {'verified': True, 'mode': 'node-local'}}

    def recovery_config(self):
        m = self.member
        authority_owner = self.get('configmap', 'fugue-current-authority-'+m['group'])
        authority = json.loads(authority_owner['data']['authority.json'])
        if authority_owner['metadata'].get('labels', {}).get('fugue.pro/authority-store') != 'true' or authority['groupId'] != m['group']:
            raise ValueError('Member authority ownership differs')
        pods = self.inventory()
        front_ds = self.get('daemonset', m['front'])
        worker_ds = self.get('daemonset', m['workers'][authority['currentWorkerSlot']])
        front = owned_pod(pods, front_ds, m['node'])
        worker = owned_pod(pods, worker_ds, m['node'])
        nodes = json.loads(self.kube('get', 'nodes', '-l', 'fugue.io/edge-group-id='+m['group'], '-o', 'json'))
        if nodes.get('metadata', {}).get('continue'): raise ValueError('Group Node inventory incomplete')
        references = sorted(n['metadata']['name'] for n in nodes['items'] if n['metadata']['name'] != m['node'] and node_ready(n) and ANNOTATION not in n['metadata'].get('annotations', {}))
        if not references: raise ValueError('No healthy unheld reference member')
        proven = []
        for name in references:
            try: reference = owned_pod(pods, worker_ds, name)
            except ValueError: continue
            if reference['metadata'].get('annotations', {}).get('fugue.pro/source-commit') == authority['currentWorkerSourceSha']:
                proven.append(name)
        if not proven: raise ValueError('No reference running the committed Worker code')
        ref_front, ref_worker = owned_pod(pods, front_ds, proven[0]), owned_pod(pods, worker_ds, proven[0])
        previous, _ = self.activation(front['metadata']['name'])
        bridge = previous['active_slot'] == authority['currentWorkerSlot'] and worker['metadata'].get('annotations', {}).get('fugue.pro/source-commit') != authority['currentWorkerSourceSha']
        slot = authority['currentWorkerSlot']
        if bridge:
            slot = authority.get('previousWorkerSlot')
            if slot not in ('a','b') or slot == previous['active_slot'] or previous['generation'] >= authority.get('previousFrontGeneration',0):
                raise ValueError('Same-slot catch-up lacks a retained inactive authority')
            worker_ds = self.get('daemonset', m['workers'][slot])
            worker, ref_worker = owned_pod(pods, worker_ds, m['node']), owned_pod(pods, worker_ds, proven[0])
        config = dict(schema='fugue.edge-member-recovery/v1', namespace=self.policy['namespace'], component=m['component'], group=m['group'], node=m['node'],
                      front=front['metadata']['name'], frontUID=front['metadata']['uid'], worker=worker['metadata']['name'], workerUID=worker['metadata']['uid'],
                      referenceFront=ref_front['metadata']['name'], referenceFrontUID=ref_front['metadata']['uid'], referenceWorker=ref_worker['metadata']['name'], referenceWorkerUID=ref_worker['metadata']['uid'],
                      authorityUID=authority_owner['metadata']['uid'], authorityRecord=authority['currentRecordDigest'], previousState=previous,
                      activationPath=self.config['activationPath'], workerPort={'a':18443, 'b':28443}[slot], probes=m['probes'])
        if bridge: config['retainedPrevious'] = True
        if previous['active_slot'] != slot:
            config['refreshInactiveWorker'] = dict(daemonset=worker_ds['metadata']['name'], daemonsetUID=worker_ds['metadata']['uid'], nodeUID=m['node_uid'])
        return config

    def run(self, apply=False):
        node = self.node()
        annotations = node['metadata'].get('annotations', {})
        existing = annotations.get(ANNOTATION)
        state = json.loads(annotations[STATE]) if STATE in annotations else None
        if state is not None and (state.get('schema') != STATE_SCHEMA or state.get('owner') != self.owner):
            raise ValueError('Another controller owns automatic member participation')
        expected = hold(self.config)
        if existing is not None and (json.loads(existing) != expected or state is None and not self.member['adopt_hold']):
            raise ValueError('Manual release hold retained; automatic policy cannot replace it')
        public = self.public_service()
        phase = self.recovery_phase(node, public, existing)
        if phase == 'active':
            return {'node': self.member['node'], 'state': 'active', 'changed': False}
        baseline = self.readers()
        if public is None:
            for workload in [self.member['front'], *self.member['workers'].values()]:
                validate_retained_workload(self.get('daemonset', workload), self.member['group'])
        inventory = json.loads(self.kube('get', 'nodes', '-l', 'fugue.io/edge-group-id='+self.member['group'], '-o', 'json'))
        validate_node(self.config, node, inventory, baseline)
        since = state.get('since') if state else None
        if state is None or state.get('phase') != phase:
            if apply:
                with self.leases():
                    current = self.node()
                    if current['metadata']['resourceVersion'] != node['metadata']['resourceVersion']: raise ValueError('Node changed before participation transition')
                    current_public = self.public_service()
                    if ((public is None) != (current_public is None) or
                            (public and public[1] != current_public[1]) or
                            self.recovery_phase(current, current_public, existing) != phase):
                        raise ValueError('Public transport or recovery phase changed before participation transition')
                    self.transition_node(current, phase)
            return {'node': self.member['node'], 'state': phase, 'changed': apply}
        if phase == 'offline':
            return {'node': self.member['node'], 'state': phase, 'changed': False}
        since = recovery_since(node, since)
        if now()-since < dt.timedelta(seconds=self.member['stable_seconds']):
            return {'node': self.member['node'], 'state':'recovering', 'changed':False}
        if public is not None and existing is not None and self.pending_cold_start(node):
            return self.run_cold_start(public, annotations, since, apply)
        local = self.node_local_snapshot(public)
        if local is not None:
            return self.readmit_node_local(local, annotations, existing, apply, since)
        config = self.recovery_config()
        evidence = reconcile(config, apply)
        if apply and config.get('retainedPrevious') and evidence.get('verified'):
            config = self.recovery_config()
            if config.get('retainedPrevious'): raise ValueError('Retained recovery did not advance to the current authority')
            evidence = reconcile(config, apply)
        if not apply or not evidence.get('verified') or not self.approved_network_recovery(since):
            return {'node': self.member['node'], 'state': 'recovering', 'code': evidence, 'changed': False}
        # Recheck exact authority, running code, physical Node and readers under
        # the same release/authority leases before removing our own hold.
        with self.leases():
            final = self.recovery_config()
            if final['authorityRecord'] != config['authorityRecord'] or final['authorityUID'] != config['authorityUID']:
                raise ValueError('Authority changed before readmission')
            owner, target, previous, raw, worker, reference = Recovery(final).snapshot()
            if without_time(previous) != without_time(target): raise ValueError('Code catch-up not complete')
            self.readers()
            if not self.approved_network_recovery(max(since, timestamp(previous['updated_at']))):
                raise ValueError('Network recovery proof predates the current activation or expired')
            current = self.node()
            a = current['metadata'].get('annotations', {})
            if (not node_ready(current) or a.get(STATE) != annotations.get(STATE) or a.get(ANNOTATION) != existing or
                    recovery_since(current, json.loads(a[STATE])['since']) != since):
                raise ValueError('Participation ownership changed before readmission')
            self.transition_node(current, 'active', remove_hold=True)
        return {'node': self.member['node'], 'state': 'active', 'changed': True, 'code': evidence}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('policy')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--observe-handoff', action='store_true',
                        help='Only report scoped handoff evidence; never reconcile or write production state')
    parser.add_argument('--worker-release', nargs=2, metavar=('REVISION', 'IMAGE_DIGEST'))
    parser.add_argument('--evidence')
    parser.add_argument('--member-index', type=int)
    parser.add_argument('--local-origin')
    args = parser.parse_args()
    if args.observe_handoff and args.apply:
        parser.error('handoff observation cannot apply changes')
    if args.worker_release and (not args.observe_handoff or not worker_driver.matches(worker_driver.SHA, args.worker_release[0])
                                or not worker_driver.matches(worker_driver.DIGEST, args.worker_release[1])):
        parser.error('worker release requires --observe-handoff and an exact source revision and image digest')
    policy = validate(json.loads(Path(args.policy).read_text()))
    members = policy['members']
    if args.member_index is not None:
        if not 0 <= args.member_index < len(members):
            parser.error('invalid participation policy member index')
        members = [members[args.member_index]]
    if args.local_origin:
        local = urllib.parse.urlsplit(args.local_origin)
        if not re.fullmatch(r'http://(?:127\.0\.0\.1|\[::1\]):[0-9]{1,5}', args.local_origin) or not 0 < local.port <= 65535:
            parser.error('online observation origin must be literal loopback')
        policy = dict(policy, _local_origin=args.local_origin)
    elif args.evidence is None:
        parser.error('scheduled reconciliation requires an evidence destination')
    results = []
    for member in members:
        try:
            participant = Participant(policy, member)
            if args.observe_handoff:
                results.append({'node': member['node'], 'handoff': participant.observe_handoff(args.worker_release)})
            else:
                results.append(participant.run(args.apply))
        except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
            # Preserve one bounded actionable reason; the scheduled controller
            # retries later without restarting workloads or spamming alerts.
            results.append({'node': member['node'], 'state': 'waiting', 'reason': str(exc)[:512]})
    if args.evidence:
        Path(args.evidence).write_text(json.dumps({'schema': policy['schema'], 'observed_at': now().isoformat(), 'members': results}, indent=2)+'\n')
    print(canonical({'members': [{k:v for k,v in r.items() if k != 'code'} for r in results]}))


if __name__ == '__main__':
    main()
