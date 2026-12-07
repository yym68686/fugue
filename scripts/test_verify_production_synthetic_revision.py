from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import verify_production_synthetic_revision as release


ROOT = Path(__file__).resolve().parents[1]


class SyntheticRevisionTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.repo = Path(workspace.name)
        self.git('init', '-q')
        self.workflow = (ROOT / release.WORKFLOW).read_text()
        self.write(release.WORKFLOW, self.workflow)
        self.before = self.commit('source')
        run, check_output = subprocess.run, subprocess.check_output
        self.enterContext(patch.object(release.subprocess, 'run',
            side_effect=lambda cmd, **kw: run(cmd, cwd=kw.pop('cwd', self.repo), **kw)))
        self.enterContext(patch.object(release.subprocess, 'check_output',
            side_effect=lambda cmd, **kw: check_output(cmd, cwd=self.repo, **kw)))

    def git(self, *args):
        return subprocess.run(['git', *args], cwd=self.repo, check=True,
                              capture_output=True, text=True).stdout.strip()

    def write(self, path, contents):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(contents)
        self.git('add', '--', path)

    def commit(self, message):
        self.git('-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-qm', message)
        return self.git('rev-parse', 'HEAD')

    def change_job(self, name):
        marker = f'  {name}:\n'
        self.assertEqual(self.workflow.count(marker), 1)
        self.write(release.WORKFLOW, self.workflow.replace(marker, marker + '    # changed\n'))
        return self.commit(name)

    def test_unrelated_job_edit_does_not_abort_either_fixture(self):
        current = self.change_job('deploy_release_guardian')
        for lane in release.LANE_PATHS:
            release.verify(self.before, current, lane)

    def test_global_workflow_and_each_shared_job_are_fenced(self):
        for name in release.JOBS:
            with self.subTest(job=name), self.assertRaisesRegex(ValueError, 'shared gate changed'):
                release.verify(self.before, self.change_job(name), 'node-file')
        self.write(release.WORKFLOW, self.workflow.replace('name: ci', 'name: changed', 1))
        with self.assertRaisesRegex(ValueError, 'shared gate changed'):
            release.verify(self.before, self.commit('global'), 'postgres-cold')

    def test_paths_are_fenced_without_coupling_the_two_declarations(self):
        self.write('internal/controller/postgres_cold_direct.go', 'changed\n')
        current = self.commit('cold implementation')
        release.verify(self.before, current, 'node-file')
        with self.assertRaisesRegex(ValueError, 'inputs changed'):
            release.verify(self.before, current, 'postgres-cold')
        self.write(release.LANE_PATHS['node-file'][0], 'changed\n')
        updated = self.commit('volume declaration')
        with self.assertRaisesRegex(ValueError, 'inputs changed'):
            release.verify(current, updated, 'node-file')
        release.verify(current, updated, 'postgres-cold')

    def test_shared_scripts_and_nonancestral_revisions_fail_closed(self):
        self.write(release.COMMON_PATHS[0], 'changed\n')
        current = self.commit('runner dispatcher')
        for lane in release.LANE_PATHS:
            with self.assertRaisesRegex(ValueError, 'inputs changed'):
                release.verify(self.before, current, lane)
        with self.assertRaisesRegex(ValueError, 'no longer on main'):
            release.verify(current, self.before, 'node-file')


if __name__ == '__main__':
    unittest.main()
