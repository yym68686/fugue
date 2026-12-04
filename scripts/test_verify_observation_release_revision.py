import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import verify_observation_release_revision as release


ROOT = Path(__file__).resolve().parents[1]


class ObservationReleaseRevisionTests(unittest.TestCase):
    def setUp(self):
        self.workflow = (ROOT / release.WORKFLOW).read_text()
        self.registry = json.loads((ROOT / release.REGISTRY).read_text())

    def verify(self, current_workflow=None, current_registry=None, path_status=0):
        inputs = {
            'before:' + release.WORKFLOW: self.workflow,
            'after:' + release.WORKFLOW: current_workflow if current_workflow is not None else self.workflow,
            'before:' + release.REGISTRY: json.dumps(self.registry),
            'after:' + release.REGISTRY: json.dumps(current_registry if current_registry is not None else self.registry),
        }
        with patch.object(release.subprocess, 'check_output', side_effect=lambda command, **_: inputs[command[2]]), \
                patch.object(release.subprocess, 'run', return_value=subprocess.CompletedProcess([], path_status)) as diff:
            release.verify('before', 'after')
        worker = next(row for row in self.registry['components'] if row['id'] == 'observation-worker')
        paths = dict.fromkeys((*release.FENCE_PATHS, *worker['sourceRoots']))
        diff.assert_called_once_with(['git', 'diff', '--quiet', 'before', 'after', '--', *paths, release.GO_RELEASE_TESTS])

    def test_only_shared_go_release_tests_are_excluded_by_git(self):
        with tempfile.TemporaryDirectory() as directory:
            def git(*args):
                return subprocess.run(['git', '-C', directory, *args], check=True, capture_output=True, text=True).stdout

            git('init', '-q')
            for path in (release.WORKFLOW, release.REGISTRY):
                dest = Path(directory, path)
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes((ROOT / path).read_bytes())
            git('add', '.')
            git('-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-qm', 'baseline')
            before = git('rev-parse', 'HEAD').strip()
            run, check_output = subprocess.run, subprocess.check_output
            with patch.object(release.subprocess, 'check_output', side_effect=lambda cmd, **kw: check_output(cmd, cwd=directory, **kw)), \
                    patch.object(release.subprocess, 'run', side_effect=lambda cmd, **kw: run(cmd, cwd=kw.pop('cwd', directory), **kw)):
                for path, accepted in (
                    ('internal/declarativerelease/manifest_test.go', True),
                    ('internal/declarativerelease/sub/runner_test.go', True),
                    ('internal/declarativerelease/sub/runner.go', False),
                    ('internal/declarativerelease/testdata/assets.json', False),
                    ('scripts/test_verify_observation_worker_enrollment.py', False),
                ):
                    with self.subTest(path=path):
                        dest = Path(directory, path)
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        dest.write_text('new contents\n')
                        git('add', path)
                        after = git('write-tree').strip()
                        if accepted:
                            release.verify(before, after)
                        else:
                            with self.assertRaisesRegex(ValueError, 'production inputs changed'):
                                release.verify(before, after)
                        git('rm', '--cached', '-q', path)

    def test_missing_worker_sources_fail_closed(self):
        worker = next(row for row in self.registry['components'] if row['id'] == 'observation-worker')
        worker['sourceRoots'] = []
        with self.assertRaisesRegex(ValueError, 'no valid source roots'):
            self.verify()

    def test_independent_tls_deploy_changes_do_not_abort_worker(self):
        old_job = release.workflow_projection(self.workflow, ['deploy_tls_issuer'])[1]
        current_workflow = self.workflow.replace(old_job, old_job.replace('timeout-minutes: 16', 'timeout-minutes: 18'))
        self.assertNotEqual(current_workflow, self.workflow)
        registry = copy.deepcopy(self.registry)
        next(row for row in registry['components'] if row['id'] == 'tls-issuer')['sourceRoots'].append('isolated-tls-input')
        self.verify(current_workflow, registry)

    def test_shared_gate_and_observation_runner_changes_fail_closed(self):
        for name in release.JOBS:
            with self.subTest(job=name):
                marker = f'  {name}:\n'
                changed = self.workflow.replace(marker, marker + '    # changed reviewed job\n', 1)
                with self.assertRaisesRegex(ValueError, 'workflow or a shared release job changed'):
                    self.verify(current_workflow=changed)
        with self.assertRaisesRegex(ValueError, 'workflow or a shared release job changed'):
            self.verify(current_workflow='name: altered\n' + self.workflow)

    def test_registry_changes_worker_policy_and_git_errors_fail_closed(self):
        changed = copy.deepcopy(self.registry)
        worker = next(row for row in changed['components'] if row['id'] == 'observation-worker')
        worker['artifact']['buildPackage'] = './cmd/other'
        with self.assertRaisesRegex(ValueError, 'registration or global registry metadata changed'):
            self.verify(current_registry=changed)
        changed['components'].append(worker)
        with self.assertRaisesRegex(ValueError, 'registration is missing or duplicated'):
            self.verify(current_registry=changed)
        for status in (1, 128):
            with self.subTest(diff_status=status), self.assertRaisesRegex(ValueError, 'inputs changed or cannot be verified'):
                self.verify(path_status=status)

    def test_every_provisioning_step_uses_the_same_current_input_check(self):
        job = release.workflow_projection(self.workflow, ['deploy_observation_worker'])[1]
        for name in ('Provision the declared standby database credential',
                     'Provision the rehearsed quality evidence retention capability',
                     'Provision the rehearsed sample retention capability in standby',
                     'Provision the signed heartbeat retention standby capability',
                     'Verify the Observation Worker inputs at deployment'):
            body = job.split(f'- name: {name}\n', 1)[1].split('      - ', 1)[0]
            self.assertIn('git fetch origin main\n', body)
            self.assertIn('python3 -B -m scripts.verify_observation_release_revision HEAD origin/main\n', body)

    def test_comparison_stage_reuses_rollout_and_heartbeat_checks_without_provisioning(self):
        job = release.workflow_projection(self.workflow, ['deploy_observation_worker'])[1]
        before = job.index('bash scripts/passive_asn_comparison_stage.sh preflight')
        deploy = job.index('uses: ./.github/actions/deploy-declarative-component')
        after = job.index('bash scripts/passive_asn_comparison_stage.sh verify')
        self.assertLess(job.index('verify_observation_heartbeat_worker_recovery'), before)
        self.assertLess(before, deploy)
        self.assertLess(deploy, job.index('verify_observation_heartbeat_standby'))
        self.assertLess(job.index('verify_observation_heartbeat_standby'), after)
        script = 'scripts/passive_asn_comparison_stage.sh'
        self.assertIn(script, release.FENCE_PATHS)
        self.assertIn('--credential unavailable', (ROOT / script).read_text())
        for name in ('Provision the declared standby database credential',
                     'Provision the rehearsed quality evidence retention capability',
                     'Provision the rehearsed sample retention capability in standby',
                     'Provision the signed heartbeat retention standby capability'):
            step = job.split(f'- name: {name}\n', 1)[1].split('      - ', 1)[0]
            self.assertIn("steps.comparison_stage.outputs.selected != 'true'", step)

    def test_release_entrypoint_fits_github_workflow_file_limit(self):
        self.assertLessEqual((ROOT / release.WORKFLOW).stat().st_size, 500 * 1024)

    def test_prewrite_rejection_does_not_upload_a_missing_heartbeat_baseline(self):
        job = release.workflow_projection(self.workflow, ['deploy_observation_worker'])[1]
        upload = job.split('name: fugue-heartbeat-retention-worker-${{', 1)[0].rsplit('      - uses:', 1)[1]
        self.assertIn("steps.heartbeat_capture.outcome == 'success'", upload)
        self.assertIn("steps.enrollment_selection.outputs.recovery == 'true'", upload)
        self.assertIn("steps.enrollment_custody.outcome == 'success'", upload)

    def test_comparison_issuer_mode_does_not_enter_the_continuous_renewal_gate(self):
        job = release.workflow_projection(self.workflow, ['deploy_observation_identity'])[1]
        compare = 'steps.comparison_binding.outputs.selected'
        legacy = job.split('id: binding_mode\n', 1)[1].split('      - ', 1)[0]
        self.assertIn(compare + " != 'true'", legacy)
        before = job.index('bash scripts/observation_issuer_release.sh comparison-preflight')
        deploy = job.index('uses: ./.github/actions/deploy-declarative-component')
        after = job.index('bash scripts/observation_issuer_release.sh comparison-verify')
        self.assertLess(before, deploy)
        self.assertLess(deploy, after)
        renewed = job.split('name: Observe continuous renewal when required by the exact binding\n', 1)[1]
        self.assertIn("steps.binding_mode.outputs.worker_renewal == 'required'", renewed.split('      - ', 1)[0])


if __name__ == '__main__':
    unittest.main()
