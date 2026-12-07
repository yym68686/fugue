"""Read-only production gate for replacing a serving SSH front.

The selected Service stays as-is. This captures the exact predecessor and
checks that the staged front serves every currently published binding.
"""

import argparse
import os
from pathlib import Path
import time

from scripts import observe_managed_ssh_front as observation
from scripts import reconcile_managed_ssh_runtime as ssh_runtime
from scripts import select_managed_ssh_transport as transport
from scripts import stage_managed_ssh_fronts as front_stage
from scripts.reconcile_agent_edge_trust import canonical, kubectl, strict_json
from scripts.run_managed_ssh_transport import api_origin
from scripts.run_managed_ssh_transport import await_evidence


ROOT = Path('deploy/environments/production/managed-ssh')
SLOT = 'fugue.pro/ssh-front-slot'


def inventory(current, edge):
    spec = transport.projection(current['spec'])
    annotations = current['metadata'].get('annotations', {})
    generation = annotations.get(transport.GENERATION, '')
    intent = edge['binding_publication']['intent_digest']
    config = {'namespace': edge['namespace'], 'service': edge['public_service'],
              'previousServiceUID': edge['service_uid']}
    if not generation.isascii() or not generation.isdecimal() or len(generation) > 16 or int(generation) < 1:
        raise ValueError('serving Service generation missing')
    transport.validate_service(current, config, spec, int(generation), 'serving', intent)
    if (spec['selector'] != edge['pod_labels'] or set(spec['selector']) != {SLOT}
            or spec['type'] != 'ClusterIP' or spec['externalIPs'] != [edge['public_address']]
            or spec['externalTrafficPolicy'] != 'Local' or spec['internalTrafficPolicy'] != 'Local'
            or spec['publishNotReadyAddresses']):
        raise ValueError('serving Service differs from enrolled runtime transport')
    ports = spec['ports']
    raw = annotations.get(transport.BINDINGS, '')
    if not isinstance(raw, str) or not raw or len(raw.encode()) > 128*1024:
        raise ValueError('exact bounded serving binding inventory required')
    bindings = strict_json(raw)
    if not isinstance(bindings, dict) or not 1 <= len(ports) == len(bindings) <= 100:
        raise ValueError('serving port and binding counts differ')
    entries = {}
    for port in ports:
        number = port['port']
        if (type(number) is not int or not 1024 <= number <= 65535 or number in entries
                or port != {'name': 'ssh-'+str(number), 'protocol': 'TCP', 'port': number, 'targetPort': number}):
            raise ValueError('serving port mapping differs')
        binding = bindings.get(str(number))
        if (not isinstance(binding, dict) or type(binding.get('public_port')) is not int
                or binding['public_port'] != number
                or any(not isinstance(binding.get(k), str) or not binding[k] for k in ('app_id', 'tenant_id', 'identity_id', 'id'))):
            raise ValueError('serving binding ownership is incomplete')
        entries[number] = binding
    if len({binding['app_id'] for binding in entries.values()}) != len(entries):
        raise ValueError('serving binding applications are ambiguous')
    return entries


def verify_binding_inventory(entries, candidate):
    seen = set()
    for binding in candidate['bindings']:
        port = binding['public_port']
        stored = entries.get(port)
        if stored is None or port in seen or any(stored[k] != binding[k] for k in ('app_id', 'tenant_id', 'identity_id')) or stored['id'] != binding['binding_id']:
            raise ValueError('candidate binding ownership differs from serving port')
        seen.add(port)
    if seen != entries.keys():
        raise ValueError('candidate does not cover all serving ports')


def observe(stage, edge, api, probe, kube=kubectl, observe_candidate=observation.observe):
    namespace, service, node = (edge[k] for k in ('namespace', 'public_service', 'edge_id'))
    def read(*args):
        return strict_json(kube(['get', *args, '-n', namespace, '-o', 'json']))

    current = read('service', service)
    entries = inventory(current, edge)
    old_slot = current['spec']['selector'][SLOT]
    pods = read('pods', '-l', SLOT+'='+old_slot, '--field-selector', 'status.phase!=Failed,status.phase!=Succeeded', '--chunk-size=3')
    if pods.get('metadata', {}).get('continue') or len(pods['items']) != 1:
        raise ValueError('serving predecessor Pod selection is ambiguous')
    old = pods['items'][0]
    statuses = old['status'].get('containerStatuses', [])
    if (old['metadata'].get('deletionTimestamp') or old['spec'].get('nodeName') != node
            or len(statuses) != 1 or statuses[0].get('ready') is not True
            or statuses[0].get('imageID', '').removeprefix('docker-pullable://') != edge['image']):
        raise ValueError('serving predecessor is not the enrolled Ready executor')
    def endpoints():
        return observation.endpoint_witness(current, old, read('endpointslices', '-l', 'kubernetes.io/service-name='+service), entries)

    old_endpoint = endpoints()
    candidate = observe_candidate(stage, node, [entries[port]['app_id'] for port in sorted(entries)], api, probe, kube=kube, public=True)
    verify_binding_inventory(entries, candidate)
    if (candidate['selector'] == current['spec']['selector']
            or candidate['pod']['metadata']['uid'] == old_endpoint['pod_uid']):
        raise ValueError('candidate and serving executor must be different')
    latest = read('service', service)
    if (latest['metadata']['uid'] != current['metadata']['uid']
            or latest['metadata']['resourceVersion'] != current['metadata']['resourceVersion']
            or old_endpoint != endpoints()):
        raise ValueError('serving predecessor changed during observation')
    return {'verified': True, 'service': service, 'service_uid': current['metadata']['uid'],
            'serving_generation': int(current['metadata']['annotations'][transport.GENERATION]),
            'serving_intent_digest': current['metadata']['annotations'][transport.INTENT],
            'serving_selection_digest': current['metadata']['annotations'][transport.SELECTION],
            'serving_pod_uid': old_endpoint['pod_uid'], 'candidate_pod_uid': candidate['pod']['metadata']['uid'],
            'candidate_selector': candidate['selector'], 'candidate_image': candidate['image'],
            'route_digest': candidate['route_digest'], 'ports': sorted(entries)}


def run(config, probe_binary):
    if (set(config) != {'schema', 'stageDigest', 'runtimeDigest', 'nodes', 'observationAttempt'}
            or config['schema'] != 'fugue.ssh-serving-handoff-observation/v1'
            or type(config['observationAttempt']) is not int or not 1 <= config['observationAttempt'] <= 999):
        raise ValueError('explicit read-only SSH handoff observation required')
    stage = strict_json((ROOT/'front-stage.json').read_bytes())
    runtime = strict_json((ROOT/'runtime.json').read_bytes())
    if config['stageDigest'] != front_stage.digest(stage) or config['runtimeDigest'] != front_stage.digest(runtime):
        raise ValueError('handoff observation differs from the exact stage or runtime')
    nodes = config['nodes']
    if not isinstance(nodes, list) or not 1 <= len(nodes) <= 8 or len(set(nodes)) != len(nodes):
        raise ValueError('explicit bounded edge cohort required')
    edges = runtime['runtime']['required_edges']
    selected = []
    for node in nodes:
        front_stage.name(node)
        previous = [edge for edge in edges if edge['edge_id'] == node]
        desired = [entry for entry in stage['nodes'] if entry['id'] == node]
        if len(previous) != 1 or len(desired) != 1 or previous[0]['public_address'] != desired[0]['publicAddress'] or previous[0]['edge_group_id'] != desired[0]['group']:
            raise ValueError('edge is not enrolled in both predecessor runtime and exact stage')
        selected.append(previous[0])
    state = strict_json(kubectl(['get', 'configmap', runtime['runtimeConfigMap'], '-n', runtime['controllerNamespace'], '-o', 'json']))
    metadata = state['metadata']
    if (metadata.get('deletionTimestamp') or metadata.get('labels', {}).get('app.kubernetes.io/managed-by') != ssh_runtime.MANAGER
            or metadata.get('annotations', {}).get(ssh_runtime.GENERATION) != str(runtime['generation'])
            or metadata['annotations'].get(ssh_runtime.DIGEST) != config['runtimeDigest']
            or state['data']['runtime.json'] != canonical(runtime['runtime'])
            or state['data']['declaration.json'] != canonical(runtime)):
        raise ValueError('enrolled production SSH runtime differs from declaration')
    origin = api_origin(stage)
    token = os.environ.get('FUGUE_API_KEY')
    if not token:
        raise ValueError('administrator observation credential required')
    api = lambda path: observation.read_json(origin+path, token)
    probe = lambda target, identity: observation.probe_identity(probe_binary, target, identity)
    results = []
    deadline = time.monotonic() + 180
    for edge in selected:
        try:
            result = await_evidence(lambda: observe(stage, edge, api, probe), deadline)
            results.append(dict(result, node=edge['edge_id']))
        except (ValueError, KeyError) as failure:
            results.append({'node': edge['edge_id'], 'verified': False, 'first_unmet': str(failure)})
    return {'schema': config['schema'], 'verified': all(result['verified'] for result in results),
            'observation_attempt': config['observationAttempt'],
            'authorizes_traffic': False, 'stage_digest': config['stageDigest'],
            'runtime_digest': config['runtimeDigest'], 'observations': results}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('declaration', type=Path)
    parser.add_argument('--probe-binary', required=True)
    args = parser.parse_args()
    result = run(strict_json(args.declaration.read_bytes()), args.probe_binary)
    print(canonical(result))
    raise SystemExit(0 if result['verified'] else 1)
