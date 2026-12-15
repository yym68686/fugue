from pathlib import Path
import json
import os
import tempfile
import unittest

from scripts import release_operations as operations
from scripts import select_production_maintenance as maintenance
from scripts import select_dns_configuration as dns
from scripts.test_run_node_worker_handoff import pinned


class RuntimePlanTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(directory.name)
        self.path = operations.WORKER + 'one.json'
        self.worker = Path(self.path)
        self.worker.parent.mkdir(parents=True)
        self.worker.write_text(json.dumps(pinned()))

    def test_standalone_handoff_reuses_executor_validator(self):
        plan = operations.plan('a' * 40, 'b' * 40, {self.path: 'M'})
        self.assertEqual(plan['operations'], ['node-worker-handoff'])
        self.assertEqual(plan['workerDeclaration'], self.path)
        self.worker.write_text('{}')
        with self.assertRaisesRegex(ValueError, 'unexpected fields'):
            operations.worker_declaration({self.path: 'M'})

    def test_ambiguous_or_non_regular_declarations_do_not_select_a_writer(self):
        for changes in ({self.path: 'D'}, {self.path: 'T'},
                        {self.path: 'A', operations.WORKER + 'two.json': 'A'},
                        {self.path: 'A', operations.FRONT[0] + 'x.json': 'D'},
                        {self.path: 'A', operations.FRONT[1] + 'x.json': 'M'},
                        {operations.WORKER + 'nested/one.json': 'A'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                operations.worker_declaration(changes)
        self.worker.rename('config')
        self.worker.symlink_to(Path('config').resolve())
        with self.assertRaisesRegex(ValueError, 'regular file'):
            operations.worker_declaration({self.path: 'A'})

    def test_dns_and_maintenance_share_existing_selection(self):
        paths = {dns.TRANSPORT_DECLARATION: 'M', maintenance.LOCAL_NODE_RESOURCE_EXECUTOR[0]: 'M'}
        plan = operations.plan('a' * 40, 'b' * 40, paths)
        self.assertEqual(plan['operations'], ['dns_public_observation', 'dns_transport', 'local_node_resources'])
        self.assertEqual(plan['workerDeclaration'], '')
        paths[dns.STANDBY_OBSERVATION] = 'A'
        with self.assertRaisesRegex(ValueError, 'isolated'):
            operations.plan('a' * 40, 'b' * 40, paths)

    def test_other_production_inputs_are_visible_without_promising_execution(self):
        path = operations.ROOT + 'future/other.json'
        plan = operations.plan('a' * 40, 'b' * 40, {path: 'M'})
        self.assertEqual(plan['productionInputs'], [path])
        self.assertEqual(plan['operations'], [])
