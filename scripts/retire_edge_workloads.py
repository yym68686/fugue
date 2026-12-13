"""Safely retire declared unselected legacy edge and DNS workloads."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time
from typing import NamedTuple
from urllib.parse import urlsplit

from scripts.reconcile_agent_edge_trust import canonical, strict_json


NAME_RE = re.compile(r'^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$')
RETIRED_SELECTOR = {'fugue.io/retired-slot': 'true'}


def run_kubectl(*args):
    res = subprocess.run(['kubectl', *args], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=135 if "rollout" in args else 60)
    if res.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args[:4])} failed (rc={res.returncode}): {res.stderr.strip()[:400]}")
    return res.stdout


def digest(value):
    return 'sha256:' + hashlib.sha256(canonical(value).encode()).hexdigest()


def validate(config):
    if set(config) - {'resume'} != {'schema', 'generation', 'namespace', 'protectedServices', 'workloads'}:
        raise ValueError('complete edge-workload-retire declaration required')
    if config['schema'] != 'fugue.edge-workload-retire/v1':
        raise ValueError('unsupported edge-workload-retire schema')
    if type(config['generation']) is not int or config['generation'] < 1:
        raise ValueError('positive generation required')
    if not isinstance(config['namespace'], str) or not NAME_RE.fullmatch(config['namespace']):
        raise ValueError('valid namespace required')
    if not isinstance(config['protectedServices'], list) or not config['protectedServices']:
        raise ValueError('non-empty protectedServices list required')
    for svc in config['protectedServices']:
        if not isinstance(svc, str) or not NAME_RE.fullmatch(svc):
            raise ValueError(f'invalid protected service {svc}')
    if not isinstance(config['workloads'], list) or not config['workloads']:
        raise ValueError('non-empty workloads list required')
    seen = set()
    for w in config['workloads']:
        if set(w) != {'kind', 'name', 'reason'}:
            raise ValueError('workload entry requires kind, name, reason')
        if w['kind'] not in {'Deployment', 'DaemonSet'}:
            raise ValueError(f"unsupported workload kind {w['kind']}")
        if not isinstance(w['name'], str) or not NAME_RE.fullmatch(w['name']):
            raise ValueError(f"invalid workload name {w['name']}")
        if not isinstance(w['reason'], str) or not w['reason'].strip():
            raise ValueError(f"non-empty reason required for {w['name']}")
        key = (w['kind'], w['name'])
        if key in seen:
            raise ValueError(f'duplicate workload {key}')
        seen.add(key)
    return config


def selector_matches_labels(selector, labels):
    if not selector:
        return False
    return all(labels.get(k) == v for k, v in selector.items())


def workload_already_retired(workload_obj):
    kind = workload_obj['kind']
    if kind == 'Deployment':
        return workload_obj.get('spec', {}).get('replicas') == 0
    if kind == 'DaemonSet':
        ns = workload_obj.get('spec', {}).get('template', {}).get('spec', {}).get('nodeSelector', {})
        return ns == RETIRED_SELECTOR
    return False


def identity(obj):
    meta = obj['metadata']
    if not meta.get('uid') or not meta.get('resourceVersion') or meta.get('deletionTimestamp'):
        raise RuntimeError('missing or terminating workload identity')
    return {'uid': meta['uid'], 'resourceVersion': meta['resourceVersion']}


def retire_patch(obj):
    tests = [{'op': 'test', 'path': '/metadata/' + key, 'value': value}
             for key, value in identity(obj).items()]
    if obj['kind'] == 'Deployment':
        change = {'op': 'add', 'path': '/spec/replicas', 'value': 0}
    else:
        change = {'op': 'add', 'path': '/spec/template/spec/nodeSelector', 'value': RETIRED_SELECTOR}
    return 'json', tests + [change]


def controller(obj):
    return next((ref for ref in obj['metadata'].get('ownerReferences', []) if ref.get('controller') is True), {})


def runtime_references(pods, namespace):
    """Index exact in-use destinations, including old Pods that outlived their controller."""
    subscriptions, retained = {}, {}
    for pod in pods:
        for container in pod['spec'].get('containers', []):
            for var in container.get('env', []):
                name, value = var['name'], var.get('value')
                if name == 'FUGUE_EDGE_ROUTE_BUNDLE_URL':
                    url = urlsplit(value or '')
                    if not url.hostname or url.scheme not in ('http', 'https') or '$' in url.hostname:
                        raise RuntimeError('cannot identify a Worker subscription')
                    host = url.hostname.rstrip('.')
                    parts = host.split('.')
                    if len(parts) == 1 or parts[1] == namespace:
                        subscriptions.setdefault(parts[0], set()).add(pod['metadata']['uid'])
                if name == 'FUGUE_EDGE_FRONT_WORKER_TRANSPORT':
                    transport = strict_json(value or '')
                    if not isinstance(transport.get('retained'), list):
                        raise RuntimeError('unknown Front transport retention')
                    for worker in transport['retained']:
                        identity = (transport['group'], transport['node'], worker['slot'], worker['source'])
                        retained.setdefault(worker['image'], set()).add(identity)
    return subscriptions, retained


def publication_scopes(spec):
    scopes = set()
    for container in spec.get('containers', []):
        for var in container.get('env', []):
            if var['name'] in ('FUGUE_PLATFORM_ARTIFACT_SCOPE', 'FUGUE_EDGE_PLATFORM_ARTIFACT_SCOPE'):
                scopes.add(var.get('value') or '')
    return scopes


def workload_dependencies(obj, members, services, references, kube):
    subscriptions, retained = references
    template = obj['spec']['template']
    spec = template['spec']
    reasons, scopes = set(), publication_scopes(spec)
    if '' in scopes:
        reasons.add('publication scope unresolved')
        scopes.remove('')
    for service in services:
        if subscriptions.get(service):
            reasons.add('Worker subscription still targets ' + service)
    labels = template['metadata']['labels']
    identity = (labels.get('fugue.io/edge-group-id'), labels.get('fugue.io/edge-node'), labels.get('fugue.io/edge-slot'),
                template['metadata'].get('annotations', {}).get('fugue.pro/source-commit'))
    for container in spec.get('containers', []):
        for target in retained.get(container['image'].split('@')[-1], ()):
            if all(not observed or observed == expected for observed, expected in zip(identity, target)):
                reasons.add('retained in Front worker transport' if all(identity) else 'ambiguous retained Worker identity')
    if not workload_already_retired(obj):
        if spec.get('hostNetwork') or any(port.get('hostPort') for c in spec.get('containers', []) for port in c.get('ports', [])):
            reasons.add('direct node ingress requires a protected handoff')
        for pod in members:
            roles = {c['name'] for c in pod['spec'].get('containers', [])}
            if 'edge-front' in roles and not pod['metadata'].get('deletionTimestamp'):
                path = '/api/v1/namespaces/{namespace}/pods/{name}:7831/proxy/edge/tcp-connections'.format(**pod['metadata'])
                try:
                    data = json.loads(kube('get', '--raw', path))
                    if type(data.get('count')) is not int or data.get('active') != [] or data['count'] != 0:
                        reasons.add('Front has retained connections or incomplete inventory')
                except (RuntimeError, ValueError, subprocess.SubprocessError):
                    reasons.add('Front connection inventory unavailable')
            # The legacy scale-down lane has no authority lock or signed runtime
            # observation. A live executor must finish its protected handoff first.
            reasons.add('live Pod requires verified traffic, Agent, diagnostic and rollback withdrawal')
        if scopes:
            reasons.add('signed full and gray scope withdrawal required')
    return sorted(scopes), reasons


def listed_resources(kube, namespace, kind):
    scope = {'nodes': (), 'endpointslices': ('-A',)}.get(kind, ('-n', namespace))
    result = json.loads(kube('get', kind, '-o', 'json', *scope))
    if result.get('metadata', {}).get('continue') or not isinstance(result.get('items'), list):
        raise RuntimeError('incomplete ' + kind + ' inventory')
    return result['items']


class Inventory(NamedTuple):
    services: dict
    ready: set
    replicasets: list
    pods: list
    slices: list
    references: tuple
    kube: object


def inventory(kube, config):
    def listed(kind):
        return listed_resources(kube, config['namespace'], kind)

    services = {svc['metadata']['name']: svc['spec'].get('selector') for svc in listed('services')}
    for name in config['protectedServices']:
        if not services.get(name):
            raise RuntimeError(f'protected service {name} missing or has empty selector')
    nodes = listed('nodes')
    if not nodes or any(selector_matches_labels(RETIRED_SELECTOR, node['metadata'].get('labels', {})) for node in nodes):
        raise RuntimeError('cannot prove retired selector excludes every node')
    ready = {node['metadata']['name'] for node in nodes if not node['metadata'].get('deletionTimestamp') and
             any(c['type'] == 'Ready' and c['status'] == 'True' for c in node['status'].get('conditions', []))}
    pods = listed('pods')
    references = runtime_references(pods, config['namespace'])
    return Inventory(services, ready, listed('replicasets'), pods, listed('endpointslices'), references, kube)


def inspect_workload(obj, config, live):
    services, ready, replicasets, pods, slices, references, kube = live
    meta, spec, status = obj['metadata'], obj['spec'], obj.get('status', {})
    kind = obj['kind']
    unsafe = False
    owners = {meta['uid']}
    reasons = set()
    if kind == 'Deployment':
        for rs in replicasets:
            owner = controller(rs)
            if owner.get('kind') == kind and owner.get('name') == meta['name']:
                if owner.get('uid') != meta['uid']:
                    reasons.add('previous workload incarnation still has a ReplicaSet')
                owners.add(rs['metadata']['uid'])
    members = []
    for pod in pods:
        ref = controller(pod)
        if ref.get('uid') in owners:
            members.append(pod)
        elif ref.get('kind') == kind and ref.get('name') == meta['name']:
            reasons.add('previous workload incarnation still has a Pod')
    labels = [spec['template']['metadata']['labels']] + [p['metadata']['labels'] for p in members]
    matched = sorted(service for service, selector in services.items()
                     if any(selector_matches_labels(selector, label) for label in labels))
    for service in matched:
        if service in config['protectedServices']:
            unsafe = True
            reasons.add('selected by protected service ' + service)
        elif not workload_already_retired(obj) or members:
            reasons.add('selected by service ' + service)
    scopes, dependencies = workload_dependencies(obj, members, matched, references, kube)
    reasons.update(dependencies)
    ids = {p['metadata']['uid'] for p in members}
    names = {p['metadata']['name'] for p in members}
    addresses = {ip['ip'] for p in members for ip in p['status'].get('podIPs', [])}
    addresses.update(p['status']['podIP'] for p in members if p['status'].get('podIP'))
    for item in slices:
        service = item['metadata'].get('labels', {}).get('kubernetes.io/service-name', '')
        # The Kubernetes API encodes an empty EndpointSlice as null.
        endpoints = item['endpoints']
        if endpoints is None:
            continue
        if not isinstance(endpoints, list):
            raise RuntimeError('invalid EndpointSlice inventory')
        for ep in endpoints:
            ref = ep.get('targetRef') or {}
            same_namespace = ref.get('namespace', item['metadata'].get('namespace', config['namespace'])) == config['namespace']
            if ref.get('uid') in ids or (same_namespace and ref.get('name') in names) or addresses.intersection(ep['addresses']):
                reasons.add('still referenced by EndpointSlice ' + item['metadata']['name'])
            elif same_namespace and service in config['protectedServices'] and not ref.get('uid'):
                unsafe = True
                reasons.add('unidentified endpoint on protected service ' + service)
    for pod in members:
        node = pod['spec'].get('nodeName')
        if node and node not in ready:
            unsafe = True
            reasons.add('execution unknown on unreachable node ' + node)
        if pod['metadata'].get('deletionTimestamp'):
            reasons.add('terminating Pod remains')
    retired = workload_already_retired(obj)
    if retired:
        if members:
            reasons.add('owned Pods remain')
        fields = ('replicas', 'readyReplicas', 'availableReplicas', 'updatedReplicas', 'terminatingReplicas') if kind == 'Deployment' else (
            'desiredNumberScheduled', 'currentNumberScheduled', 'numberReady', 'numberAvailable', 'numberMisscheduled', 'updatedNumberScheduled')
        if status.get('observedGeneration') != meta['generation'] or any(status.get(key, 0) for key in fields):
            reasons.add('controller has not confirmed zero instances')
    return {**identity(obj), 'kind': kind, 'name': meta['name'], 'alreadyRetired': retired,
            'pods': sorted(names), 'podUIDs': sorted(ids), 'scopes': scopes, 'matchingServices': matched,
            'blockers': sorted(reasons), 'unsafeToWait': unsafe, 'verified': retired and not reasons}


def read_workload(kube, ns, entry):
    obj = json.loads(kube('-n', ns, 'get', entry['kind'].lower(), entry['name'], '-o', 'json'))
    if obj['kind'] != entry['kind'] or obj['metadata']['name'] != entry['name'] or obj['metadata']['namespace'] != ns:
        raise RuntimeError('workload identity changed')
    return obj


def confirm_retirement(kube, config, entry, expected, sleep):
    for attempt in range(10):
        obj = read_workload(kube, config['namespace'], entry)
        if obj['metadata']['uid'] != expected['uid'] or not workload_already_retired(obj):
            raise RuntimeError('workload identity or desired state changed after retirement')
        result = inspect_workload(obj, config, inventory(kube, config))
        if result['verified']:
            return result
        if result['unsafeToWait']:
            break
        if attempt < 9:
            sleep(min(12, 2 ** (attempt + 1)))
    raise RuntimeError('retirement unconfirmed for ' + entry['name'] + ': ' + ', '.join(result['blockers']))


def reconcile(config, evidence_path, apply=False, kube=run_kubectl, sleep=time.sleep, plan=None):
    validate(config)
    if apply and 'resume' in config:
        raise ValueError('isolated resume cannot retire other workloads')
    ns = config['namespace']
    targets = [read_workload(kube, ns, entry) for entry in config['workloads']]
    live = inventory(kube, config)
    results = [inspect_workload(obj, config, live) for obj in targets]
    evidence = {'schema': 'fugue.edge-workload-retire-evidence/v1', 'declarationDigest': digest(config),
                'generation': config['generation'], 'applied': False,
                'protectedServices': sorted(config['protectedServices']), 'workloads': results}

    def save():
        if evidence_path:
            out = Path(evidence_path)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(evidence, indent=2, sort_keys=True) + '\n')

    for item, entry in zip(results, config['workloads']):
        item['reason'] = entry['reason']
        item['action'] = 'blocked' if item['blockers'] else ('noop' if item['verified'] else 'would_retire')
    save()
    if not apply:
        return evidence
    if plan != evidence:
        raise RuntimeError('retirement declaration or live evidence differs from the reviewed preview')
    for item in results:
        if item['blockers']:
            raise RuntimeError(item['name'] + ': ' + ', '.join(item['blockers']))
    for item in results:
        if item['verified']:
            continue
        obj = read_workload(kube, ns, item)
        before = inspect_workload(obj, config, inventory(kube, config))
        if any(before[k] != item[k] for k in before):
            raise RuntimeError('retirement preconditions changed before patch')
        patch_type, payload = retire_patch(obj)
        kube('-n', ns, 'patch', item['kind'].lower(), item['name'], '--type=' + patch_type, '-p', json.dumps(payload))
        item['action'] = 'verification_pending'
        save()
        item.update(confirm_retirement(kube, config, item, before, sleep))
        item['action'] = 'retired'
        save()
    evidence['applied'] = True
    save()
    return evidence


def main():
    parser = argparse.ArgumentParser(description='Retire declared unselected edge and DNS workloads.')
    parser.add_argument('config', help='Path to edge-workload-retire declaration JSON')
    parser.add_argument('--apply', action='store_true', help='Apply retirement patches and verify zero scheduled')
    parser.add_argument('--evidence', default='', help='Optional evidence JSON output path')
    parser.add_argument('--plan', help='Exact preflight result for an apply operation')
    args = parser.parse_args()
    config = strict_json(Path(args.config).read_text())
    plan = strict_json(Path(args.plan).read_text()) if args.plan else None
    result = reconcile(config, args.evidence, apply=args.apply, plan=plan)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
