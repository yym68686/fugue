import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import select_production_maintenance as plan
from scripts.recover_longhorn_snapshot import canonical
from scripts.test_recover_longhorn_snapshot import approval, config


class SelectionTests(unittest.TestCase):
    outputs = [*plan.DECLARATIONS, *plan.RUNNER_JOB_INPUTS, 'cleanup_observer', 'cleanup_executor', 'cnpg_retention', 'local_node_resources', 'platform_wildcard']

    def setUp(self):
        self.repo = tempfile.TemporaryDirectory()
        self.addCleanup(self.repo.cleanup)
        self.root = Path(self.repo.name)
        self.git('init', '-q')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test@example.test')
        self.git('config', 'commit.gpgsign', 'false')
        git_patch = patch.object(plan, 'git', side_effect=self.git)
        git_patch.start()
        self.addCleanup(git_patch.stop)
        self.write(plan.REVIEW + '/review.json', config())
        self.write(plan.REVIEW + '/approval.json', approval(config()))
        self.base = self.commit()

    def git(self, *args):
        return subprocess.check_output(['git', '-C', self.repo.name, *args], text=True)

    def write(self, path, content):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(content))

    def commit(self):
        self.git('add', '-A')
        self.git('commit', '-qm', 'fixture')
        return self.git('rev-parse', 'HEAD').strip()

    def request(self, c, a=None):
        path = plan.REQUESTS + hashlib.sha256(canonical(c).encode()).hexdigest()
        self.write(path + '/review.json', c)
        self.write(path + '/approval.json', a or approval(c))
        return path

    def test_code_docs_workflow_or_legacy_changes_do_not_select_a_writer(self):
        for path in ('scripts/recover_longhorn_snapshot.py', 'scripts/test_expand_postgres_volume.py',
                     'scripts/reconcile_postgres_protection.py', 'scripts/reconcile_node_participation.py',
                     '.github/workflows/ci.yml', '.github/workflows/daily-audit.yml', 'docs/notes.md',
                     'scripts/test_cnpg_backup_retention.py', 'scripts/cnpg_backup_history.py',
                     'scripts/publish_node_resource_policy.py', 'scripts/test_install_local_node_resource_policy.py',
                     plan.REVIEW + '/approval.json'):
            self.write(path, {'changed': True})
        self.assertEqual(plan.select(self.base, self.commit()), dict.fromkeys(self.outputs, False))

    def test_configuration_intents_select_only_their_own_writer(self):
        for name, path in plan.DECLARATIONS.items():
            with self.subTest(name=name):
                before = self.git('rev-parse', 'HEAD').strip()
                self.write(path, {'changed': True})
                self.assertEqual(plan.select(before, self.commit()), {key: key == name for key in self.outputs})

    def test_node_file_volume_probe_requires_an_explicit_fixture_declaration(self):
        self.write("scripts/verify_node_file_volume_fixture.sh", {"changed": True})
        code = self.commit()
        self.assertEqual(plan.select(self.base, code), dict.fromkeys(self.outputs, False))
        self.write(plan.ROOT + "/node-file/volume-fixture.json", {"run": 1})
        self.assertEqual(plan.select(code, self.commit()), {key: key == "node_file_volume_fixture" for key in self.outputs})

    def test_ssh_handoff_observation_does_not_select_the_traffic_writer(self):
        self.write('scripts/observe_managed_ssh_serving_handoff.py', {'changed': True})
        code = self.commit()
        self.assertEqual(plan.select(self.base, code), dict.fromkeys(self.outputs, False))
        self.write(plan.SSH + 'handoff-observation.json', {'changed': True})
        self.assertEqual(plan.select(code, self.commit()), {key: key == 'managed_ssh_handoff_observation' for key in self.outputs})

    def test_observer_changes_never_select_snapshot_recovery(self):
        self.write(plan.OBSERVER + 'observe.py', {'updated': True})
        self.assertEqual(plan.select(self.base, self.commit()), {**dict.fromkeys(self.outputs, False), 'cleanup_observer': True})

    def test_postgres_cold_requires_an_explicit_synthetic_declaration(self):
        self.write("scripts/verify_postgres_cold_synthetic.sh", {"changed": True})
        code = self.commit()
        self.assertEqual(plan.select(self.base, code), dict.fromkeys(self.outputs, False))
        self.write(plan.ROOT + "/postgres-cold/synthetic.json", {"run": 1})
        self.assertEqual(plan.select(code, self.commit()), {key: key == "postgres_cold_synthetic" for key in self.outputs})

    def test_log_courier_probe_requires_an_explicit_production_declaration(self):
        self.write("scripts/verify_log_courier_route.sh", {"changed": True})
        self.write("scripts/log_courier_probe_objects.jq", {"changed": True})
        code = self.commit()
        self.assertEqual(plan.select(self.base, code), dict.fromkeys(self.outputs, False))
        self.write(plan.OBSERVABILITY + "log-courier-probe.json", {"run": 1})
        self.assertEqual(plan.select(code, self.commit()), {key: key == "observability_configuration" for key in self.outputs})

    def test_runner_only_tests_or_reader_barriers_do_not_select_production_mutations(self):
        for path in ('scripts/test_reconcile_app_tcp_transport.py', 'scripts/app_tcp_transport_ci.sh', 'scripts/compiler_input_storage.py', 'deploy/releases/automation-shadow-worker/database.json'):
            self.write(path, {'changed': True})
        self.assertEqual(plan.select(self.base, self.commit()), dict.fromkeys(self.outputs, False))

    def test_cleanup_executor_publishes_pinned_runtime_but_not_observer(self):
        self.write(plan.CLEANUP_EXECUTOR, {'mode': 'observe'})
        first = self.commit()
        expected = {key: key == 'cleanup_executor' for key in self.outputs}
        self.assertEqual(plan.select(self.base, first), expected)
        self.write('scripts/run_longhorn_snapshot_cleanup.py', {'version': 2})
        second = self.commit()
        self.assertEqual(plan.select(first, second), expected)
        self.write('.github/workflows/ci.yml', {'change': True})
        self.assertEqual(plan.select(second, self.commit()), dict.fromkeys(self.outputs, False))

    def test_cnpg_retention_installs_only_when_its_inputs_change(self):
        before = self.base
        for path in plan.CNPG_RETENTION_EXECUTOR:
            with self.subTest(path=path):
                self.write(path, {'updated': True})
                after = self.commit()
                self.assertEqual(plan.select(before, after), {key: key == 'cnpg_retention' for key in self.outputs})
                before = after

    def test_local_node_resources_publish_on_declaration_or_local_executor_changes(self):
        before = self.base
        for path in plan.LOCAL_NODE_RESOURCE_EXECUTOR:
            with self.subTest(path=path):
                self.write(path, {'updated': True})
                after = self.commit()
                self.assertEqual(plan.select(before, after), {key: key == 'local_node_resources' for key in self.outputs})
                before = after

    def test_only_raising_a_remote_updater_does_not_reinstall_local_policy(self):
        path = plan.ROOT + '/node-resource-policy/targets.json'
        cfg = dict(generation=1, nodes=["one", "two"], minimum_updater_version="v3")
        self.write(path, cfg)
        before = self.commit()
        self.write(path, dict(cfg, generation=2, minimum_updater_version_by_node={"one": "v4"}))
        self.assertFalse(plan.select(before, self.commit())['local_node_resources'])
        self.write(plan.ROOT + '/node-resource-policy/policy.json', {"changed": True})
        self.assertTrue(plan.select(before, self.commit())['local_node_resources'])

    def test_formatting_does_not_replay_configuration_intent(self):
        path = plan.DECLARATIONS['expansion']
        self.write(path, {'size': '10Gi'})
        before = self.commit()
        (self.root / path).write_text(' { "size" : "10Gi" }\n')
        self.assertFalse(plan.select(before, self.commit())['expansion'])

    def test_platform_wildcard_selects_only_its_declared_renewal(self):
        before = self.base
        self.write(plan.PLATFORM_WILDCARD_EXECUTOR[0], {'version': 1})
        before = self.commit()
        self.write(plan.PLATFORM_WILDCARD_SIGNER, {'generation': 1})
        after = self.commit()
        self.assertEqual(plan.select(before, after), {key: key == 'platform_wildcard' for key in self.outputs})
        before = after
        self.write(plan.PLATFORM_WILDCARD_PREVIEW, {'version': 1})
        after = self.commit()
        self.assertEqual(plan.select(before, after), {key: key == 'platform_wildcard' for key in self.outputs})
        before = after
        for path in plan.PLATFORM_WILDCARD_EXECUTOR:
            self.write(path, {'version': 1})
            if path == plan.PLATFORM_WILDCARD_EXECUTOR[0]:
                self.write(path, {'version': 2})
            after = self.commit()
            self.assertEqual(plan.select(before, after), {key: key == 'platform_wildcard' for key in self.outputs})
            before = after

    def test_cpu_weight_rollback_must_be_explicit(self):
        path = plan.DECLARATIONS['control_plane_cpu']
        self.write(path, {'previousWeight': 100, 'weight': 150})
        before = self.commit()
        (self.root / path).unlink()
        with self.assertRaisesRegex(ValueError, 'explicit declaration'):
            plan.select(before, self.commit())

    def test_runner_jobs_select_the_same_inputs_without_a_build_or_waiting_for_the_runner(self):
        self.write(plan.SSH_IDENTITY_MAINTENANCE, {'generation': 1})
        self.write(plan.SSH_TRANSPORT_OPERATION, {'generation': 1})
        self.write(plan.FIXED_NODE_RETENTION + 'test.json', {'generation': 1})
        before = self.commit()
        seq = 1
        for name, inputs in plan.RUNNER_JOB_INPUTS.items():
            for path in inputs:
                seq += 1
                with self.subTest(name=name, path=path):
                    target = path + ('fixture.json' if path.endswith('/') else '')
                    self.write(target, {'generation': seq})
                    after = self.commit()
                    expected = {
                        key: (key in plan.RUNNER_JOB_INPUTS and plan.touches({target: 'M'}, plan.RUNNER_JOB_INPUTS[key]))
                        for key in self.outputs
                    }
                    self.assertEqual(plan.select(before, after), expected)
                    before = after

    def test_no_runner_for_absent_ssh_intent_or_an_unrelated_prefix(self):
        for path in ('cmd/fugue-ssh-probe-other/example.go', 'internal/sshmaintenance-extra/test.go', plan.SSH + 'transport-lookalike/test.json', 'scripts/run_managed_ssh_transport.py'):
            self.write(path, {'fixture': True})
        after = self.commit()
        self.assertEqual(plan.select(self.base, after), dict.fromkeys(self.outputs, False))
        self.write(plan.SSH_TRANSPORT_OPERATION, {'generation': 1})
        before = self.commit()
        (self.root / plan.SSH_TRANSPORT_OPERATION).unlink()
        self.assertFalse(plan.select(before, self.commit())['managed_ssh_transport'])

    def test_new_approval_targets_exact_declaration_and_cannot_be_modified(self):
        c = {**config(), 'snapshotUID': 'new-snapshot-uid'}
        path = self.request(c)
        approved = self.commit()
        self.assertEqual(plan.select(self.base, approved)['snapshot_request'], path)
        self.write(path + '/approval.json', {**approval(c), 'maxWaitSeconds': 61})
        with self.assertRaisesRegex(ValueError, 'append-only'):
            plan.select(approved, self.commit())
        self.git('rm', '-r', path)
        removed = self.commit()
        self.request(c)
        with self.assertRaisesRegex(ValueError, 'previously used digest'):
            plan.select(removed, self.commit())

    def test_historical_approval_and_wrong_digest_never_select_apply(self):
        self.request(config())
        with self.assertRaisesRegex(ValueError, 'legacy snapshot authorization'):
            plan.select(self.base, self.commit())
        before = self.git('rev-parse', 'HEAD').strip()
        self.request({**config(), 'snapshotUID': 'new-snapshot-uid'}, approval(config()))
        with self.assertRaisesRegex(ValueError, 'approval targets another snapshot'):
            plan.select(before, self.commit())

    def test_go_test_files_do_not_select_production_maintenance_jobs(self):
        self.write(plan.SSH_IDENTITY_MAINTENANCE, {'generation': 1})
        self.write(plan.SSH_TRANSPORT_OPERATION, {'generation': 1})
        before = self.commit()
        for path in ('cmd/fugue-agent-edge-keyring/main_test.go', 'cmd/fugue-ssh-identity-maintenance/main_test.go', 'internal/sshmaintenance/plan_test.go', 'cmd/fugue-ssh-probe/main_test.go'):
            self.write(path, {'test': True})
        after = self.commit()
        self.assertEqual(plan.select(before, after), dict.fromkeys(self.outputs, False))
        self.write('cmd/fugue-agent-edge-keyring/main.go', {'prod': True})
        prod_after = self.commit()
        self.assertEqual(plan.select(after, prod_after), {key: key in {'agent_edge_activation', 'agent_edge_trust'} for key in self.outputs})
