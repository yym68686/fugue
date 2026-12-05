"""Validate the Observation Worker's inputs before provisioning its database."""

import json
import subprocess
import sys

from scripts.verify_dns_configuration_revision import workflow_projection


WORKFLOW = '.github/workflows/ci.yml'
REGISTRY = 'deploy/releases/components.json'
JOBS = (
    'prepush', 'component-build', 'deploy_schema', 'observability_configuration',
    'storage_policy', 'deploy_observation_worker',
)
FENCE_PATHS = (
    '.github/actions/deploy-declarative-component',
    'cmd/fugue-declarative-release', 'internal/declarativerelease', 'go.mod', 'go.sum',
    'deploy/releases/observation-worker', 'deploy/releases/schema',
    'deploy/releases/observation-identity',
    'deploy/environments/production/cnpg-controller/release.json',
    'deploy/environments/production/observability/scrape-policy.json',
    'deploy/environments/production/storage-policy/policy.json',
    'internal/schemamigrate/platform_quality_evidence_retention.sql',
    'internal/schemamigrate/platform_quality_evidence_retention_activate.sql',
    'internal/schemamigrate/observation_sample_retention*.sql',
    'scripts/rehearse_observation_writer_fence.sh',
    'scripts/check_passive_asn_diagnostic_identity.sh',
    'scripts/rehearse_passive_asn_kubernetes.sh',
    'scripts/provision_observation_worker_database.py',
    'scripts/deploy_passive_asn_enrollment.py',
    'scripts/observe_passive_asn_enrollment_prerequisites.py',
    'scripts/prepare_observation_worker_diagnostic_wiring.py',
    'scripts/test_prepare_observation_worker_diagnostic_wiring.py',
    'scripts/passive_asn_comparison_access.py',
    'scripts/passive_asn_comparison_stage.sh',
    'scripts/passive_asn_inventory_access.py',
    'scripts/passive_asn_serving_evidence.py',
    'scripts/verify_passive_asn_comparison.py',
    'scripts/test_verify_passive_asn_comparison.py',
    'scripts/verify_passive_asn_worker_binding.py',
    'scripts/verify_observation_identity_standby.py',
    'scripts/verify_observation_worker_enrollment.py',
    'scripts/test_verify_observation_worker_enrollment.py',
    'scripts/test_provision_observation_worker_database.py',
    'scripts/provision_quality_evidence_retention.py',
    'scripts/test_provision_quality_evidence_retention.py',
    'scripts/provision_observation_sample_retention.py',
    'scripts/test_provision_observation_sample_retention.py',
    'scripts/provision_observation_heartbeat_retention.py',
    'scripts/apply_observation_heartbeat_retention_handoff.py',
    'scripts/test_apply_observation_heartbeat_retention_handoff.py',
    'scripts/verify_observation_heartbeat_standby.py',
    'scripts/verify_observation_heartbeat_worker_recovery.py',
    'scripts/verify_observation_rollback_floor.py',
    'scripts/verify_observation_writer_handoff.py',
    'scripts/verify_observation_release_revision.py',
    'scripts/test_verify_observation_release_revision.py',
    'scripts/verify_dns_configuration_revision.py',
    'scripts/select_dns_configuration.py',
)
# The production action builds the Go release executable, not its test
# package. Keep everything else in the shared implementation directory
# (including non-Go assets) in the revision fence.
GO_RELEASE_TESTS = ':(exclude,glob)internal/declarativerelease/**/*_test.go'


def registry_projection(raw):
    registry = json.loads(raw)
    components = registry.pop('components')
    selected = [row for row in components if row['id'] == 'observation-worker']
    if len(selected) != 1:
        raise ValueError('observation-worker registration is missing or duplicated')
    return registry, selected[0]


def verify(before, after):
    def git_file(revision, name):
        return subprocess.check_output(['git', 'show', f'{revision}:{name}'], text=True)

    if workflow_projection(git_file(before, WORKFLOW), JOBS) != workflow_projection(git_file(after, WORKFLOW), JOBS):
        raise ValueError('Observation Worker workflow or a shared release job changed')
    registration = registry_projection(git_file(before, REGISTRY))
    if registration != registry_projection(git_file(after, REGISTRY)):
        raise ValueError('Observation Worker registration or global registry metadata changed')
    roots = registration[1]['sourceRoots']
    if not isinstance(roots, list) or not roots or not all(isinstance(path, str) and path for path in roots):
        raise ValueError('Observation Worker registration has no valid source roots')
    paths = tuple(dict.fromkeys((*FENCE_PATHS, *roots)))
    diff = subprocess.run(['git', 'diff', '--quiet', before, after, '--', *paths, GO_RELEASE_TESTS])
    if diff.returncode:
        raise ValueError('Observation Worker production inputs changed or cannot be verified')


if __name__ == '__main__':
    try:
        verify(*sys.argv[1:])
    except (KeyError, TypeError, ValueError, OSError, subprocess.CalledProcessError) as err:
        raise SystemExit(str(err)) from err
