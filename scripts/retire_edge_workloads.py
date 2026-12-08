"""Safely retire declared unselected legacy edge and DNS workloads."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time

from scripts.reconcile_agent_edge_trust import canonical, strict_json


NAME_RE = re.compile(r'^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$')
RETIRED_SELECTOR = {'fugue.io/retired-slot': 'true'}


def run_kubectl(*args):
    res = subprocess.run(['kubectl', *args], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
    if res.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args[:4])} failed (rc={res.returncode}): {res.stderr.strip()[:400]}")
    return res.stdout


def digest(value):
    return 'sha256:' + hashlib.sha256(canonical(value).encode()).hexdigest()


def validate(config):
    if set(config) != {'schema', 'generation', 'namespace', 'protectedServices', 'workloads'}:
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


def ensure_unselected(workload_obj, protected_services):
    pod_labels = workload_obj.get('spec', {}).get('template', {}).get('metadata', {}).get('labels', {})
    for svc_name, svc_selector in protected_services.items():
        if selector_matches_labels(svc_selector, pod_labels):
            raise RuntimeError(
                f"refusing to retire {workload_obj['kind']}/{workload_obj['metadata']['name']}: "
                f"pod labels match active protected service {svc_name}"
            )


def workload_already_retired(workload_obj):
    kind = workload_obj['kind']
    if kind == 'Deployment':
        return workload_obj.get('spec', {}).get('replicas') == 0
    if kind == 'DaemonSet':
        ns = workload_obj.get('spec', {}).get('template', {}).get('spec', {}).get('nodeSelector', {})
        return ns == RETIRED_SELECTOR
    return False


def retire_patch(workload_obj):
    if workload_obj['kind'] == 'Deployment':
        return 'merge', {'spec': {'replicas': 0}}
    return 'json', [{'op': 'replace', 'path': '/spec/template/spec/nodeSelector', 'value': RETIRED_SELECTOR}]


def wait_zero_scheduled(kube, namespace, kind, name, timeout_seconds=90, poll_seconds=3, sleep=time.sleep):
    deadline = time.monotonic() + timeout_seconds
    while True:
        obj = json.loads(kube('-n', namespace, 'get', kind.lower(), name, '-o', 'json'))
        if kind == 'Deployment':
            if obj.get('spec', {}).get('replicas') == 0 and obj.get('status', {}).get('availableReplicas', 0) == 0:
                return {'replicas': 0, 'availableReplicas': 0}
        else:
            if obj.get('status', {}).get('desiredNumberScheduled', 0) == 0:
                return {'desiredNumberScheduled': 0, 'currentNumberScheduled': obj.get('status', {}).get('currentNumberScheduled', 0)}
        if time.monotonic() >= deadline:
            raise TimeoutError(f'timed out waiting for {kind}/{name} to scale to zero')
        sleep(poll_seconds)


def reconcile(config, evidence_path, apply=False, kube=run_kubectl, sleep=time.sleep):
    validate(config)
    ns = config['namespace']

    protected = {}
    for svc_name in config['protectedServices']:
        svc = json.loads(kube('-n', ns, 'get', 'service', svc_name, '-o', 'json'))
        sel = svc.get('spec', {}).get('selector') or {}
        if not sel:
            raise RuntimeError(f'protected service {svc_name} has empty selector')
        protected[svc_name] = sel

    results = []
    for entry in config['workloads']:
        kind, name = entry['kind'], entry['name']
        obj = json.loads(kube('-n', ns, 'get', kind.lower(), name, '-o', 'json'))
        ensure_unselected(obj, protected)
        already = workload_already_retired(obj)
        item = {
            'kind': kind,
            'name': name,
            'reason': entry['reason'],
            'alreadyRetired': already,
            'action': 'noop' if already else ('retire' if apply else 'would_retire'),
        }
        if apply and not already:
            patch_type, payload = retire_patch(obj)
            kube('-n', ns, 'patch', kind.lower(), name, f'--type={patch_type}', '-p', json.dumps(payload))
            item['verified'] = wait_zero_scheduled(kube, ns, kind, name, sleep=sleep)
        results.append(item)

    evidence = {
        'schema': 'fugue.edge-workload-retire-evidence/v1',
        'declarationDigest': digest(config),
        'generation': config['generation'],
        'applied': apply,
        'protectedServices': sorted(protected),
        'workloads': results,
    }
    if evidence_path:
        out = Path(evidence_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(evidence, indent=2, sort_keys=True) + '\n')
    return evidence


def main():
    parser = argparse.ArgumentParser(description='Retire declared unselected edge and DNS workloads.')
    parser.add_argument('config', help='Path to edge-workload-retire declaration JSON')
    parser.add_argument('--apply', action='store_true', help='Apply retirement patches and verify zero scheduled')
    parser.add_argument('--evidence', default='', help='Optional evidence JSON output path')
    args = parser.parse_args()
    config = strict_json(Path(args.config).read_text())
    result = reconcile(config, args.evidence, apply=args.apply)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
