import copy
import json
from pathlib import Path
import tempfile
import unittest

from scripts import reconcile_cluster_dns as mod


def sample_config():
    return {
        'schema': 'fugue.cluster-dns-reconcile/v1',
        'generation': 1,
        'coredns': {'namespace': 'kube-system', 'deployment': 'coredns', 'replicas': 2, 'removeNodeSelectorKeys': ['node-role.kubernetes.io/control-plane'], 'preferredNodes': ['node-cp', 'node-worker-a'], 'upstreamService': 'fugue-fugue-dns-upstream', 'kubeDNSService': 'kube-dns'},
        'nodeLocalDNS': {'namespace': 'kube-system', 'daemonSet': 'fugue-fugue-node-local-dns-active', 'configMap': 'fugue-fugue-node-local-dns', 'mode': 'iptables', 'localIP': '169.254.20.10', 'kubeDNSServiceIP': '10.43.0.10', 'upstreamService': 'fugue-fugue-dns-upstream', 'targetNodes': ['node-worker-a', 'node-edge-us', 'node-edge-de']},
    }


class FakeCluster:
    def __init__(self):
        self.nodes = {
            name: {'metadata': {'name': name}, 'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
            for name in ('node-cp', 'node-worker-a', 'node-edge-us', 'node-edge-de')
        }
        self.coredns_deploy = {'metadata': {'name': 'coredns', 'namespace': 'kube-system'}, 'spec': {'replicas': 1, 'template': {'spec': {'nodeSelector': {'kubernetes.io/os': 'linux', 'node-role.kubernetes.io/control-plane': 'true'}}}}, 'status': {'readyReplicas': 1}}
        self.coredns_pods = [{'metadata': {'name': 'coredns-1'}, 'spec': {'nodeName': 'node-cp'}, 'status': {'phase': 'Running', 'conditions': [{'type': 'Ready', 'status': 'True'}]}}]
        self.coredns_endpoints = ['10.42.0.10']
        self.cm = {'data': {'Corefile.shadow': 'bind 169.254.20.10\nforce_tcp\n', 'Corefile.iptables': 'bind 169.254.20.10 10.43.0.10\nforce_tcp\n'}}
        self.ds = {
            'metadata': {'name': 'fugue-fugue-node-local-dns-active', 'namespace': 'kube-system'},
            'spec': {
                'updateStrategy': {'type': 'OnDelete'},
                'template': {
                    'metadata': {'labels': {'app.kubernetes.io/component': 'node-local-dns-active', 'fugue.io/node-local-dns-mode': 'shadow'}, 'annotations': {'checksum/node-local-dns-config': 'old'}},
                    'spec': {
                        'affinity': {'nodeAffinity': {'requiredDuringSchedulingIgnoredDuringExecution': {'nodeSelectorTerms': [{'matchExpressions': [{'key': 'kubernetes.io/hostname', 'operator': 'In', 'values': ['node-worker-a']}]}]}}},
                        'containers': [{'name': 'node-cache', 'args': ['-localip', '169.254.20.10', '-conf', '/etc/Corefile', '-upstreamsvc', 'fugue-fugue-dns-upstream']}],
                        'volumes': [{'name': 'config-volume', 'configMap': {'name': 'fugue-fugue-node-local-dns', 'items': [{'key': 'Corefile.shadow', 'path': 'Corefile.base'}]}}],
                    },
                },
            },
        }
        self.nld_pods = {'node-worker-a': self._make_nld_pod('node-worker-a', 'shadow')}
        self.setup_error_nodes = set()
        self.calls = []

    def _make_nld_pod(self, node_name, mode, checksum=None):
        args = ['-localip', '169.254.20.10' if mode == 'shadow' else '169.254.20.10,10.43.0.10', '-conf', '/etc/Corefile', '-upstreamsvc', 'fugue-fugue-dns-upstream']
        key = 'Corefile.shadow' if mode == 'shadow' else 'Corefile.iptables'
        if checksum is None:
            checksum = self.ds['spec']['template']['metadata'].get('annotations', {}).get('checksum/node-local-dns-config', 'old')
        return {
            'metadata': {'name': f'nld-{node_name}-{mode}', 'labels': {'fugue.io/node-local-dns-mode': mode}, 'annotations': {'checksum/node-local-dns-config': checksum}},
            'spec': {'nodeName': node_name, 'containers': [{'name': 'node-cache', 'args': args}], 'volumes': [{'name': 'config-volume', 'configMap': {'name': 'fugue-fugue-node-local-dns', 'items': [{'key': key, 'path': 'Corefile.base'}]}}]},
            'status': {'phase': 'Running', 'conditions': [{'type': 'Ready', 'status': 'True'}]},
        }

    def kube(self, *args):
        self.calls.append(args)
        if args == ('get', 'nodes', '-o', 'json'):
            return json.dumps({'items': list(self.nodes.values())})
        if args[:2] == ('get', '--raw'):
            path = args[2]
            for node_name, pod in self.nld_pods.items():
                if f"/{pod['metadata']['name']}:9253/proxy/metrics" in path:
                    val = 1 if node_name in self.setup_error_nodes else 0
                    return f'coredns_nodecache_setup_errors_total{{errortype="iptables"}} {val}\n'
            raise RuntimeError(f'pod metrics not found for {path}')
        if args[:2] == ('-n', 'kube-system'):
            rest = args[2:]
            if rest == ('get', 'deployment', 'coredns', '-o', 'json'):
                return json.dumps(self.coredns_deploy)
            if rest == ('get', 'daemonset', 'fugue-fugue-node-local-dns-active', '-o', 'json'):
                return json.dumps(self.ds)
            if rest == ('get', 'configmap', 'fugue-fugue-node-local-dns', '-o', 'json'):
                return json.dumps(self.cm)
            if rest == ('get', 'pods', '-l', 'k8s-app=kube-dns', '-o', 'json'):
                return json.dumps({'items': self.coredns_pods})
            if rest == ('get', 'pods', '-l', 'app.kubernetes.io/component=node-local-dns-active', '-o', 'json'):
                return json.dumps({'items': list(self.nld_pods.values())})
            if rest[:2] == ('get', 'endpoints'):
                return json.dumps({'subsets': [{'addresses': [{'ip': ip} for ip in self.coredns_endpoints]}]})
            if rest[:3] == ('patch', 'deployment', 'coredns'):
                ops = json.loads(rest[-1])
                for op in ops:
                    if op['path'] == '/spec/replicas':
                        self.coredns_deploy['spec']['replicas'] = op['value']
                        self.coredns_deploy['status']['readyReplicas'] = op['value']
                        self.coredns_pods.append({'metadata': {'name': 'coredns-2'}, 'spec': {'nodeName': 'node-worker-a'}, 'status': {'phase': 'Running', 'conditions': [{'type': 'Ready', 'status': 'True'}]}})
                        self.coredns_endpoints = ['10.42.0.10', '10.42.1.10']
                    elif op['path'] == '/spec/template/spec/nodeSelector':
                        self.coredns_deploy['spec']['template']['spec']['nodeSelector'] = op['value']
                    elif op['path'] == '/spec/template/spec/affinity':
                        self.coredns_deploy['spec']['template']['spec']['affinity'] = op['value']
                return '{}'
            if rest[:3] == ('patch', 'configmap', 'fugue-fugue-node-local-dns'):
                patch = json.loads(rest[-1])
                self.cm.setdefault('data', {}).update(patch.get('data', {}))
                return '{}'
            if rest[:3] == ('patch', 'daemonset', 'fugue-fugue-node-local-dns-active'):
                patch = json.loads(rest[-1])
                self.ds['spec']['template'] = copy.deepcopy(patch['spec']['template'])
                mode = self.ds['spec']['template']['metadata']['labels']['fugue.io/node-local-dns-mode']
                targets = mod.current_ds_target_nodes(self.ds)
                for node in targets:
                    if node not in self.nld_pods:
                        self.nld_pods[node] = self._make_nld_pod(node, mode)
                return '{}'
            if rest[:2] == ('delete', 'pod'):
                pod_name = rest[2]
                mode = self.ds['spec']['template']['metadata']['labels']['fugue.io/node-local-dns-mode']
                for node, pod in list(self.nld_pods.items()):
                    if pod['metadata']['name'] == pod_name:
                        self.nld_pods[node] = self._make_nld_pod(node, mode)
                return '{}'
        raise AssertionError(f'unexpected kubectl args: {args}')


class ReconcileClusterDNSTests(unittest.TestCase):
    def test_preview_does_not_mutate_cluster(self):
        cluster = FakeCluster()
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / 'plan.json'
            result = mod.reconcile(sample_config(), str(evidence), apply=False, kube=cluster.kube, sleep=lambda _: None)
            self.assertFalse(result['applied'])
            self.assertEqual(result['coredns']['beforeReplicas'], 1)
            self.assertEqual(result['nodeLocalDNS']['nodesNeedingUpdate'], ['node-worker-a', 'node-edge-us', 'node-edge-de'])
            self.assertFalse(any(call[2] in ('patch', 'delete') for call in cluster.calls if len(call) > 2))

    def test_apply_scales_coredns_and_rolls_out_nld_one_node_at_a_time(self):
        cluster = FakeCluster()
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / 'result.json'
            result = mod.reconcile(sample_config(), str(evidence), apply=True, kube=cluster.kube, sleep=lambda _: None)
            self.assertTrue(result['applied'])
            self.assertEqual(result['coredns']['verified']['readyReplicas'], 2)
            self.assertEqual(len(result['coredns']['verified']['nodes']), 2)
            self.assertEqual([item['node'] for item in result['nodeLocalDNS']['nodeVerifications']], ['node-worker-a', 'node-edge-us', 'node-edge-de'])
            self.assertEqual(cluster.coredns_deploy['spec']['template']['spec']['nodeSelector'], {'kubernetes.io/os': 'linux'})

    def test_apply_aborts_on_node_setup_error(self):
        cluster = FakeCluster()
        cluster.setup_error_nodes.add('node-edge-us')
        with self.assertRaisesRegex(RuntimeError, 'setup_errors=1'):
            mod.reconcile(sample_config(), '', apply=True, kube=cluster.kube, sleep=lambda _: None)
        self.assertNotIn('node-edge-de', cluster.nld_pods)

    def test_production_declaration_is_valid(self):
        cfg = mod.strict_json(Path('deploy/environments/production/cluster-dns/config.json').read_text())
        mod.validate(cfg)



    def test_apply_patches_configmap_cache_and_rolls_existing_iptables_pods_by_checksum(self):
        cluster = FakeCluster()
        corefile_body = '\n'.join([
            'cluster.local:53 {',
            '    errors',
            '    cache {',
            '        success 9984 30',
            '        denial 9984 5',
            '    }',
            '    bind 169.254.20.10 10.43.0.10',
            '    forward . __PILLAR__CLUSTER__DNS__ {',
            '        force_tcp',
            '    }',
            '}',
        ]) + '\n'
        cluster.cm = {'data': {'Corefile': corefile_body, 'Corefile.shadow': corefile_body, 'Corefile.iptables': corefile_body}}
        cluster.nld_pods = {
            'node-worker-a': cluster._make_nld_pod('node-worker-a', 'iptables', checksum='old-sha'),
            'node-edge-us': cluster._make_nld_pod('node-edge-us', 'iptables', checksum='old-sha'),
            'node-edge-de': cluster._make_nld_pod('node-edge-de', 'iptables', checksum='old-sha'),
        }
        cluster.ds['spec']['template']['spec']['affinity']['nodeAffinity']['requiredDuringSchedulingIgnoredDuringExecution']['nodeSelectorTerms'][0]['matchExpressions'][0]['values'] = ['node-worker-a', 'node-edge-us', 'node-edge-de']
        cfg = sample_config()
        cfg['nodeLocalDNS']['clusterLocalCache'] = {'success': '9984 30 30', 'denial': '9984 15 15', 'prefetch': '1 1m 20%'}
        result = mod.reconcile(cfg, '', apply=True, kube=cluster.kube, sleep=lambda _: None)
        self.assertEqual(result['nodeLocalDNS']['configMapPatchKeys'], ['Corefile', 'Corefile.iptables', 'Corefile.shadow'])
        self.assertEqual(result['nodeLocalDNS']['nodesNeedingUpdate'], ['node-worker-a', 'node-edge-us', 'node-edge-de'])
        self.assertIn('success 9984 30 30', cluster.cm['data']['Corefile.iptables'])
        self.assertIn('denial 9984 15 15', cluster.cm['data']['Corefile.iptables'])
        self.assertIn('prefetch 1 1m 20%', cluster.cm['data']['Corefile.iptables'])
        new_sha = result['nodeLocalDNS']['corefileSha']
        for node in ('node-worker-a', 'node-edge-us', 'node-edge-de'):
            self.assertEqual(cluster.nld_pods[node]['metadata']['annotations']['checksum/node-local-dns-config'], new_sha)


if __name__ == '__main__':
    unittest.main()
