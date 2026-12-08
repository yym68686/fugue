import json
from pathlib import Path
import tempfile
import unittest

from scripts import retire_edge_workloads as mod


def sample_config():
    return {
        'schema': 'fugue.edge-workload-retire/v1',
        'generation': 1,
        'namespace': 'fugue-system',
        'protectedServices': ['fugue-dns-public-de'],
        'workloads': [
            {'kind': 'DaemonSet', 'name': 'fugue-dns-de-f', 'reason': 'retired slot'},
            {'kind': 'Deployment', 'name': 'fugue-dns-independent-a', 'reason': 'isolated candidate'},
        ],
    }


class FakeCluster:
    def __init__(self, de_f_selected=False):
        self.services = {
            'fugue-dns-public-de': {
                'metadata': {'name': 'fugue-dns-public-de'},
                'spec': {'selector': {'app.kubernetes.io/component': 'dns-de-f' if de_f_selected else 'dns-de-h'}},
            }
        }
        self.workloads = {
            ('daemonset', 'fugue-dns-de-f'): {
                'kind': 'DaemonSet',
                'metadata': {'name': 'fugue-dns-de-f'},
                'spec': {
                    'template': {
                        'metadata': {'labels': {'app.kubernetes.io/component': 'dns-de-f'}},
                        'spec': {'nodeSelector': {'kubernetes.io/hostname': 'node-de'}},
                    }
                },
                'status': {'desiredNumberScheduled': 1, 'currentNumberScheduled': 1},
            },
            ('deployment', 'fugue-dns-independent-a'): {
                'kind': 'Deployment',
                'metadata': {'name': 'fugue-dns-independent-a'},
                'spec': {
                    'replicas': 1,
                    'template': {
                        'metadata': {'labels': {'app.kubernetes.io/component': 'dns-server'}},
                        'spec': {'nodeSelector': {'kubernetes.io/hostname': 'node-de'}},
                    },
                },
                'status': {'availableReplicas': 1},
            },
        }
        self.mutations = []

    def kube(self, *args):
        assert args[:2] == ('-n', 'fugue-system')
        rest = args[2:]
        if rest[0] == 'get':
            kind, name = rest[1], rest[2]
            if kind == 'service':
                return json.dumps(self.services[name])
            return json.dumps(self.workloads[(kind, name)])
        if rest[0] == 'patch':
            kind, name = rest[1], rest[2]
            self.mutations.append((kind, name))
            obj = self.workloads[(kind, name)]
            if kind == 'deployment':
                obj['spec']['replicas'] = 0
                obj['status']['availableReplicas'] = 0
            else:
                obj['spec']['template']['spec']['nodeSelector'] = mod.RETIRED_SELECTOR
                obj['status']['desiredNumberScheduled'] = 0
                obj['status']['currentNumberScheduled'] = 0
            return '{}'
        raise AssertionError(f'unexpected args {args}')


class RetireEdgeWorkloadsTests(unittest.TestCase):
    def test_refuses_to_retire_workload_selected_by_protected_service(self):
        cluster = FakeCluster(de_f_selected=True)
        with self.assertRaisesRegex(RuntimeError, 'protected service fugue-dns-public-de'):
            mod.reconcile(sample_config(), '', apply=True, kube=cluster.kube, sleep=lambda _: None)
        self.assertEqual(cluster.mutations, [])

    def test_apply_retires_unselected_workloads(self):
        cluster = FakeCluster(de_f_selected=False)
        with tempfile.TemporaryDirectory() as tmp:
            ev = Path(tmp) / 'result.json'
            result = mod.reconcile(sample_config(), str(ev), apply=True, kube=cluster.kube, sleep=lambda _: None)
            self.assertTrue(result['applied'])
            self.assertEqual(cluster.mutations, [('daemonset', 'fugue-dns-de-f'), ('deployment', 'fugue-dns-independent-a')])

    def test_production_declaration_valid(self):
        cfg = mod.strict_json(Path('deploy/environments/production/edge-workload-retire/config.json').read_text())
        mod.validate(cfg)


if __name__ == '__main__':
    unittest.main()
