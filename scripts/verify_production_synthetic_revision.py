"""Keep production fixtures pinned without blocking on unrelated CI jobs."""

import subprocess
import sys

from scripts.verify_dns_configuration_revision import workflow_projection


WORKFLOW = '.github/workflows/ci.yml'
JOBS = ('production_maintenance_plan', 'prepush', 'node_file_volume_fixture')
COMMON_PATHS = (
    'scripts/production_synthetic_ci.sh',
    'scripts/production_synthetic_ci_build.sh',
    'scripts/select_production_maintenance.py',
    'scripts/verify_production_synthetic_revision.py',
    'scripts/verify_dns_configuration_revision.py',
    'scripts/select_dns_configuration.py',
    'scripts/prepush.py',
    'Makefile',
)
LANE_PATHS = {
    'node-file': (
        'deploy/environments/production/node-file/volume-fixture.json',
        'scripts/node_file_volume_fixture_ci.sh',
        'scripts/verify_node_file_volume_fixture.sh',
        'scripts/node_file_volume_fixture.jq',
    ),
    'postgres-cold': (
        'deploy/environments/production/postgres-cold/synthetic.json',
        'deploy/environments/production/cnpg-controller/release.json',
        'scripts/verify_postgres_cold_synthetic.sh',
        'scripts/postgres_cold_synthetic_objects.jq',
        'scripts/postgres_cold_synthetic_source.sh',
        'scripts/test_postgres_cold_synthetic.py',
        ':(glob)internal/controller/postgres_cold*',
        'go.mod',
        'go.sum',
    ),
}


def verify(before, after, lane):
    paths = LANE_PATHS.get(lane)
    if paths is None:
        raise ValueError('unknown production synthetic lane')
    before, after = [subprocess.check_output(
        ['git', 'rev-parse', '--verify', '--end-of-options', revision + '^{commit}'],
        text=True).strip() for revision in (before, after)]
    if subprocess.run(['git', 'merge-base', '--is-ancestor', before, after]).returncode:
        raise ValueError('synthetic fixture checkout is no longer on main')
    workflows = [subprocess.check_output(['git', 'show', f'{rev}:{WORKFLOW}'], text=True)
                 for rev in (before, after)]
    if workflow_projection(workflows[0], JOBS) != workflow_projection(workflows[1], JOBS):
        raise ValueError('synthetic fixture workflow or shared gate changed')
    if subprocess.run(['git', 'diff', '--quiet', before, after, '--', *COMMON_PATHS, *paths]).returncode:
        raise ValueError('synthetic fixture inputs changed or cannot be verified: ' + lane)


if __name__ == '__main__':
    try:
        verify(*sys.argv[1:])
    except (TypeError, ValueError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error)) from error
