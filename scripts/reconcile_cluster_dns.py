"""Declarative cluster DNS reconciler: CoreDNS HA + NodeLocal DNSCache iptables rollout."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time

from scripts.reconcile_agent_edge_trust import canonical, strict_json


def run_kubectl(*args):
    res = subprocess.run(["kubectl", *args], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
    if res.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args[:4])} failed (rc={res.returncode}): {res.stderr.strip()[:400]}")
    return res.stdout


IPV4_RE = re.compile(r'^(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)$')
NAME_RE = re.compile(r'^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$')
SETUP_ERROR_RE = re.compile(r'^coredns_nodecache_setup_errors_total\{[^}]*\}\s+([0-9eE.+-]+)$', re.MULTILINE)


def digest(value):
    return 'sha256:' + hashlib.sha256(canonical(value).encode()).hexdigest()


def validate(config):
    if set(config) != {'schema', 'generation', 'coredns', 'nodeLocalDNS'}:
        raise ValueError('complete cluster-dns declaration required')
    if config['schema'] != 'fugue.cluster-dns-reconcile/v1':
        raise ValueError('unsupported cluster-dns schema')
    if type(config['generation']) is not int or config['generation'] < 1:
        raise ValueError('positive generation required')

    cdns = config['coredns']
    if set(cdns) != {'namespace', 'deployment', 'replicas', 'removeNodeSelectorKeys', 'preferredNodes', 'upstreamService', 'kubeDNSService'}:
        raise ValueError('complete coredns section required')
    if type(cdns['replicas']) is not int or cdns['replicas'] < 2 or cdns['replicas'] > 10:
        raise ValueError('coredns replicas must be between 2 and 10')
    for key in ('namespace', 'deployment', 'upstreamService', 'kubeDNSService'):
        if not isinstance(cdns[key], str) or not NAME_RE.fullmatch(cdns[key]):
            raise ValueError(f'invalid coredns {key}')
    if not isinstance(cdns['removeNodeSelectorKeys'], list) or any(not isinstance(k, str) or not k for k in cdns['removeNodeSelectorKeys']):
        raise ValueError('invalid removeNodeSelectorKeys')
    if not isinstance(cdns['preferredNodes'], list) or not cdns['preferredNodes'] or any(not isinstance(n, str) or not NAME_RE.fullmatch(n) for n in cdns['preferredNodes']):
        raise ValueError('non-empty valid preferredNodes required')

    nld = config['nodeLocalDNS']
    required_nld_keys = {'namespace', 'daemonSet', 'configMap', 'mode', 'localIP', 'kubeDNSServiceIP', 'upstreamService', 'targetNodes'}
    if not required_nld_keys.issubset(set(nld)) or not set(nld).issubset(required_nld_keys | {'clusterLocalCache'}):
        raise ValueError('complete nodeLocalDNS section required')
    if 'clusterLocalCache' in nld:
        cache_cfg = nld['clusterLocalCache']
        if not isinstance(cache_cfg, dict) or not {'success', 'denial'}.issubset(set(cache_cfg)) or not set(cache_cfg).issubset({'success', 'denial', 'prefetch'}):
            raise ValueError('invalid nodeLocalDNS clusterLocalCache')
        for ck, cv in cache_cfg.items():
            if not isinstance(cv, str) or not cv.strip() or '\n' in cv or '{' in cv or '}' in cv:
                raise ValueError(f'invalid clusterLocalCache {ck}')
    for key in ('namespace', 'daemonSet', 'configMap', 'upstreamService'):
        if not isinstance(nld[key], str) or not NAME_RE.fullmatch(nld[key]):
            raise ValueError(f'invalid nodeLocalDNS {key}')
    if nld['mode'] not in {'shadow', 'iptables'}:
        raise ValueError('nodeLocalDNS mode must be shadow or iptables')
    if not IPV4_RE.fullmatch(nld['localIP']) or not nld['localIP'].startswith('169.254.'):
        raise ValueError('nodeLocalDNS localIP must be link-local IPv4')
    if not IPV4_RE.fullmatch(nld['kubeDNSServiceIP']) or nld['kubeDNSServiceIP'] == nld['localIP']:
        raise ValueError('nodeLocalDNS kubeDNSServiceIP must be distinct valid IPv4')
    nodes = nld['targetNodes']
    if not isinstance(nodes, list) or not nodes or len(set(nodes)) != len(nodes) or any(not isinstance(n, str) or not NAME_RE.fullmatch(n) for n in nodes):
        raise ValueError('unique valid targetNodes list required')
    return config


def node_ready(node_obj):
    for cond in node_obj.get('status', {}).get('conditions', []):
        if cond.get('type') == 'Ready' and cond.get('status') == 'True':
            return True
    return False


def pod_ready(pod_obj):
    if pod_obj.get('metadata', {}).get('deletionTimestamp'):
        return False
    if pod_obj.get('status', {}).get('phase') != 'Running':
        return False
    for cond in pod_obj.get('status', {}).get('conditions', []):
        if cond.get('type') == 'Ready' and cond.get('status') == 'True':
            return True
    return False


def desired_node_local_args(nld):
    listen_ips = nld['localIP'] if nld['mode'] == 'shadow' else f"{nld['localIP']},{nld['kubeDNSServiceIP']}"
    return ['-localip', listen_ips, '-conf', '/etc/Corefile', '-upstreamsvc', nld['upstreamService']]


def desired_corefile_key(nld):
    return 'Corefile.iptables' if nld['mode'] == 'iptables' else 'Corefile.shadow'


CLUSTER_LOCAL_CACHE_RE = re.compile(r'(cluster\.local:53\s*\{[^{}]*?\bcache\s*\{)([^{}]*)(\})', re.DOTALL)


def render_cluster_local_cache_corefile(corefile_text, cache_cfg):
    if not cache_cfg:
        return corefile_text
    lines = [
        f"        success {cache_cfg['success'].strip()}",
        f"        denial {cache_cfg['denial'].strip()}",
    ]
    if cache_cfg.get('prefetch'):
        lines.append(f"        prefetch {cache_cfg['prefetch'].strip()}")
    replacement_body = '\n' + '\n'.join(lines) + '\n    '
    updated, count = CLUSTER_LOCAL_CACHE_RE.subn(lambda m: m.group(1) + replacement_body + m.group(3), corefile_text, count=1)
    if count != 1:
        raise RuntimeError('cluster.local:53 cache block not found in Corefile')
    return updated


def pod_matches_nld_spec(pod_obj, nld, corefile_sha=None):
    labels = pod_obj.get('metadata', {}).get('labels', {})
    if labels.get('fugue.io/node-local-dns-mode') != nld['mode']:
        return False
    if corefile_sha:
        annotations = pod_obj.get('metadata', {}).get('annotations', {})
        if annotations.get('checksum/node-local-dns-config') != corefile_sha:
            return False
    containers = pod_obj.get('spec', {}).get('containers', [])
    if not containers or containers[0].get('args') != desired_node_local_args(nld):
        return False
    want_key = desired_corefile_key(nld)
    for vol in pod_obj.get('spec', {}).get('volumes', []):
        cm = vol.get('configMap')
        if cm and cm.get('name') == nld['configMap']:
            items = cm.get('items', [])
            if any(item.get('key') == want_key and item.get('path') == 'Corefile.base' for item in items):
                return True
    return False


def parse_setup_errors(metrics_text):
    values = [float(match.group(1)) for match in SETUP_ERROR_RE.finditer(metrics_text)]
    if not values:
        raise RuntimeError('coredns_nodecache_setup_errors_total metric missing')
    return sum(values)


def endpoint_ready_ips(endpoints_obj):
    ips = set()
    for subset in endpoints_obj.get('subsets', []):
        for addr in subset.get('addresses', []):
            ip = addr.get('ip')
            if ip:
                ips.add(ip)
    return sorted(ips)


def current_ds_target_nodes(ds_obj):
    terms = ds_obj.get('spec', {}).get('template', {}).get('spec', {}).get('affinity', {}).get('nodeAffinity', {}).get('requiredDuringSchedulingIgnoredDuringExecution', {}).get('nodeSelectorTerms', [])
    for term in terms:
        for expr in term.get('matchExpressions', []):
            if expr.get('key') == 'kubernetes.io/hostname' and expr.get('operator') == 'In':
                return list(expr.get('values', []))
    return []


def build_coredns_json_patch(deploy_obj, cdns):
    ops = []
    if deploy_obj.get('spec', {}).get('replicas') != cdns['replicas']:
        ops.append({'op': 'replace', 'path': '/spec/replicas', 'value': cdns['replicas']})

    node_selector = dict(deploy_obj.get('spec', {}).get('template', {}).get('spec', {}).get('nodeSelector', {}))
    removed = False
    for key in cdns['removeNodeSelectorKeys']:
        if key in node_selector:
            node_selector.pop(key)
            removed = True
    if removed:
        ops.append({'op': 'replace', 'path': '/spec/template/spec/nodeSelector', 'value': node_selector})

    want_affinity = {
        'nodeAffinity': {
            'preferredDuringSchedulingIgnoredDuringExecution': [
                {
                    'weight': 100,
                    'preference': {
                        'matchExpressions': [
                            {
                                'key': 'kubernetes.io/hostname',
                                'operator': 'In',
                                'values': list(cdns['preferredNodes']),
                            }
                        ]
                    },
                }
            ]
        }
    }
    if deploy_obj.get('spec', {}).get('template', {}).get('spec', {}).get('affinity') != want_affinity:
        op = 'replace' if 'affinity' in deploy_obj.get('spec', {}).get('template', {}).get('spec', {}) else 'add'
        ops.append({'op': op, 'path': '/spec/template/spec/affinity', 'value': want_affinity})
    return ops


def build_nld_ds_patch(ds_obj, nld, corefile_sha, node_list):
    tpl = ds_obj['spec']['template']
    volumes = []
    replaced_cm = False
    for vol in tpl['spec'].get('volumes', []):
        v = json.loads(json.dumps(vol))
        if v.get('configMap', {}).get('name') == nld['configMap']:
            v['configMap']['items'] = [{'key': desired_corefile_key(nld), 'path': 'Corefile.base'}]
            replaced_cm = True
        volumes.append(v)
    if not replaced_cm:
        raise RuntimeError(f"configMap volume {nld['configMap']} not found in DaemonSet {nld['daemonSet']}")

    containers = json.loads(json.dumps(tpl['spec']['containers']))
    containers[0]['args'] = desired_node_local_args(nld)

    labels = dict(tpl['metadata'].get('labels', {}))
    labels['fugue.io/node-local-dns-mode'] = nld['mode']

    annotations = dict(tpl['metadata'].get('annotations', {}))
    annotations['checksum/node-local-dns-config'] = corefile_sha

    affinity = {
        'nodeAffinity': {
            'requiredDuringSchedulingIgnoredDuringExecution': {
                'nodeSelectorTerms': [
                    {
                        'matchExpressions': [
                            {
                                'key': 'kubernetes.io/hostname',
                                'operator': 'In',
                                'values': list(node_list),
                            }
                        ]
                    }
                ]
            }
        }
    }
    return {
        'spec': {
            'updateStrategy': {'type': 'OnDelete'},
            'template': {
                'metadata': {
                    'labels': labels,
                    'annotations': annotations,
                },
                'spec': {
                    'affinity': affinity,
                    'containers': containers,
                    'volumes': volumes,
                },
            },
        }
    }


class FatalReconcileError(RuntimeError):
    pass


def wait_for(predicate, timeout_seconds=180, poll_seconds=3, sleep=time.sleep, description='condition'):
    deadline = time.monotonic() + timeout_seconds
    last_err = None
    while True:
        try:
            result = predicate()
            if result:
                return result
        except FatalReconcileError:
            raise
        except Exception as exc:
            last_err = exc
        if time.monotonic() >= deadline:
            detail = f': {last_err}' if last_err else ''
            raise TimeoutError(f'timed out waiting for {description}{detail}')
        sleep(poll_seconds)


def verify_coredns_ready(kube, cdns):
    ns = cdns['namespace']
    deploy = json.loads(kube('-n', ns, 'get', 'deployment', cdns['deployment'], '-o', 'json'))
    ready_replicas = deploy.get('status', {}).get('readyReplicas', 0)
    if ready_replicas < cdns['replicas']:
        return None
    pods = json.loads(kube('-n', ns, 'get', 'pods', '-l', 'k8s-app=kube-dns', '-o', 'json')).get('items', [])
    ready_nodes = sorted({p['spec']['nodeName'] for p in pods if pod_ready(p) and p.get('spec', {}).get('nodeName')})
    if len(ready_nodes) < min(2, cdns['replicas']):
        return None
    up_ep = endpoint_ready_ips(json.loads(kube('-n', ns, 'get', 'endpoints', cdns['upstreamService'], '-o', 'json')))
    kd_ep = endpoint_ready_ips(json.loads(kube('-n', ns, 'get', 'endpoints', cdns['kubeDNSService'], '-o', 'json')))
    if len(up_ep) < cdns['replicas'] or len(kd_ep) < cdns['replicas']:
        return None
    return {'readyReplicas': ready_replicas, 'nodes': ready_nodes, 'upstreamEndpoints': up_ep, 'kubeDNSEndpoints': kd_ep}


def verify_nld_node(kube, nld, node_name, corefile_sha=None):
    ns = nld['namespace']
    pods = json.loads(kube('-n', ns, 'get', 'pods', '-l', 'app.kubernetes.io/component=node-local-dns-active', '-o', 'json')).get('items', [])
    candidates = [p for p in pods if p.get('spec', {}).get('nodeName') == node_name and not p.get('metadata', {}).get('deletionTimestamp')]
    if len(candidates) != 1:
        return None
    pod = candidates[0]
    if not pod_ready(pod) or not pod_matches_nld_spec(pod, nld, corefile_sha=corefile_sha):
        return None
    pod_name = pod['metadata']['name']
    metrics = kube('get', '--raw', f'/api/v1/namespaces/{ns}/pods/{pod_name}:9253/proxy/metrics')
    setup_errors = parse_setup_errors(metrics)
    if setup_errors != 0:
        raise FatalReconcileError(f'node-local-dns pod {pod_name} on {node_name} reported setup_errors={setup_errors}')
    return {'node': node_name, 'pod': pod_name, 'mode': nld['mode'], 'setupErrors': setup_errors}


def reconcile(config, evidence_path, apply=False, kube=run_kubectl, sleep=time.sleep):
    validate(config)
    cdns = config['coredns']
    nld = config['nodeLocalDNS']

    all_nodes = {n['metadata']['name']: n for n in json.loads(kube('get', 'nodes', '-o', 'json')).get('items', [])}
    missing_nodes = [n for n in nld['targetNodes'] if n not in all_nodes]
    not_ready_nodes = [n for n in nld['targetNodes'] if n in all_nodes and not node_ready(all_nodes[n])]
    if missing_nodes or not_ready_nodes:
        raise RuntimeError(f'target nodes unavailable: missing={missing_nodes} not_ready={not_ready_nodes}')

    deploy = json.loads(kube('-n', cdns['namespace'], 'get', 'deployment', cdns['deployment'], '-o', 'json'))
    ds = json.loads(kube('-n', nld['namespace'], 'get', 'daemonset', nld['daemonSet'], '-o', 'json'))
    cm = json.loads(kube('-n', nld['namespace'], 'get', 'configmap', nld['configMap'], '-o', 'json'))

    cm_data = dict(cm.get('data', {}))
    cm_patch = {}
    cache_cfg = nld.get('clusterLocalCache')
    if cache_cfg:
        for key in ('Corefile', 'Corefile.shadow', 'Corefile.iptables'):
            if key in cm_data:
                rendered = render_cluster_local_cache_corefile(cm_data[key], cache_cfg)
                if rendered != cm_data[key]:
                    cm_patch[key] = rendered
                    cm_data[key] = rendered

    corefile_key = desired_corefile_key(nld)
    corefile_text = cm_data.get(corefile_key, '')
    if not corefile_text:
        raise RuntimeError(f'ConfigMap {nld["configMap"]} missing key {corefile_key}')
    if nld['mode'] == 'iptables':
        if nld['kubeDNSServiceIP'] not in corefile_text or 'force_tcp' not in corefile_text:
            raise RuntimeError(f'{corefile_key} must bind {nld["kubeDNSServiceIP"]} and enforce force_tcp')
    corefile_sha = hashlib.sha256(corefile_text.encode()).hexdigest()
    check_sha = corefile_sha if cache_cfg else None

    coredns_patch = build_coredns_json_patch(deploy, cdns)
    existing_nodes = current_ds_target_nodes(ds)
    nld_pods = json.loads(kube('-n', nld['namespace'], 'get', 'pods', '-l', 'app.kubernetes.io/component=node-local-dns-active', '-o', 'json')).get('items', [])
    pods_by_node = {p['spec']['nodeName']: p for p in nld_pods if p.get('spec', {}).get('nodeName') and not p.get('metadata', {}).get('deletionTimestamp')}

    plan = {
        'schema': 'fugue.cluster-dns-reconcile-evidence/v1',
        'declarationDigest': digest(config),
        'generation': config['generation'],
        'applied': apply,
        'coredns': {
            'beforeReplicas': deploy.get('spec', {}).get('replicas'),
            'beforeNodeSelector': deploy.get('spec', {}).get('template', {}).get('spec', {}).get('nodeSelector', {}),
            'patchOps': coredns_patch,
        },
        'nodeLocalDNS': {
            'mode': nld['mode'],
            'corefileSha': corefile_sha,
            'configMapPatchKeys': sorted(cm_patch.keys()),
            'existingNodes': existing_nodes,
            'targetNodes': nld['targetNodes'],
            'nodesNeedingUpdate': [
                node for node in nld['targetNodes']
                if node not in pods_by_node or not pod_matches_nld_spec(pods_by_node[node], nld, corefile_sha=check_sha)
            ],
            'nodeVerifications': [],
        },
    }

    if apply:
        if coredns_patch:
            kube('-n', cdns['namespace'], 'patch', 'deployment', cdns['deployment'], '--type=json', '-p', json.dumps(coredns_patch))
        plan['coredns']['verified'] = wait_for(
            lambda: verify_coredns_ready(kube, cdns),
            timeout_seconds=180,
            poll_seconds=3,
            sleep=sleep,
            description='CoreDNS multi-node HA readiness',
        )

        if cm_patch:
            kube('-n', nld['namespace'], 'patch', 'configmap', nld['configMap'], '--type=merge', '-p', json.dumps({'data': cm_patch}))

        # Keep existing nodes first so OnDelete pods stay intact while template updates to target mode.
        active_nodes = list(existing_nodes)
        template_patch = build_nld_ds_patch(ds, nld, corefile_sha, active_nodes)
        kube('-n', nld['namespace'], 'patch', 'daemonset', nld['daemonSet'], '--type=merge', '-p', json.dumps(template_patch))

        for node_name in nld['targetNodes']:
            if node_name not in active_nodes:
                active_nodes.append(node_name)
                ds_now = json.loads(kube('-n', nld['namespace'], 'get', 'daemonset', nld['daemonSet'], '-o', 'json'))
                step_patch = build_nld_ds_patch(ds_now, nld, corefile_sha, active_nodes)
                kube('-n', nld['namespace'], 'patch', 'daemonset', nld['daemonSet'], '--type=merge', '-p', json.dumps(step_patch))
            else:
                current_pods = json.loads(kube('-n', nld['namespace'], 'get', 'pods', '-l', 'app.kubernetes.io/component=node-local-dns-active', '-o', 'json')).get('items', [])
                for p in current_pods:
                    if p.get('spec', {}).get('nodeName') == node_name and not p.get('metadata', {}).get('deletionTimestamp'):
                        if not pod_matches_nld_spec(p, nld, corefile_sha=check_sha):
                            kube('-n', nld['namespace'], 'delete', 'pod', p['metadata']['name'], '--wait=false')

            verified = wait_for(
                lambda n=node_name: verify_nld_node(kube, nld, n, corefile_sha=check_sha),
                timeout_seconds=180,
                poll_seconds=3,
                sleep=sleep,
                description=f'node-local-dns {nld["mode"]} on {node_name}',
            )
            plan['nodeLocalDNS']['nodeVerifications'].append(verified)

        # Remove any nodes not in targetNodes if present in existing_nodes.
        final_nodes = list(nld['targetNodes'])
        if set(active_nodes) != set(final_nodes):
            ds_now = json.loads(kube('-n', nld['namespace'], 'get', 'daemonset', nld['daemonSet'], '-o', 'json'))
            final_patch = build_nld_ds_patch(ds_now, nld, corefile_sha, final_nodes)
            kube('-n', nld['namespace'], 'patch', 'daemonset', nld['daemonSet'], '--type=merge', '-p', json.dumps(final_patch))

    if evidence_path:
        out = Path(evidence_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(plan, indent=2, sort_keys=True) + '\n')
    return plan


def main():
    parser = argparse.ArgumentParser(description='Reconcile CoreDNS HA and NodeLocal DNSCache.')
    parser.add_argument('config', help='Path to cluster-dns declaration JSON')
    parser.add_argument('--apply', action='store_true', help='Apply changes and verify each node')
    parser.add_argument('--evidence', default='', help='Optional path to write evidence JSON')
    args = parser.parse_args()
    config = strict_json(Path(args.config).read_text())
    result = reconcile(config, args.evidence, apply=args.apply)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
