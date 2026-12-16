"""Select configuration-driven production writers before entering their queues."""
import json
import os
from pathlib import PurePosixPath
import re
import subprocess
import sys

from scripts.install_longhorn_snapshot_cleanup import RELEASE_PATHS as CLEANUP_EXECUTOR_PATHS
from scripts.recover_longhorn_snapshot import Recovery
from scripts.publish_node_resource_policy import updater_canary_nodes

ROOT = 'deploy/environments/production'
REVIEW = ROOT + '/local-snapshot-review'
REQUESTS = REVIEW + '/requests/'
OBSERVER = ROOT + '/local-snapshot-cleanup/'
CLEANUP_EXECUTOR = OBSERVER + 'executor.json'
CNPG_RETENTION_EXECUTOR = (
    ROOT + '/control-plane-backup-retention/install.json',
    'scripts/cnpg_backup_retention.py',
)
LOCAL_NODE_RESOURCE_EXECUTOR = (
    ROOT + '/node-resource-policy/policy.json',
    ROOT + '/node-resource-policy/targets.json',
    'scripts/install_local_node_resource_policy.py',
    'internal/api/node_resource_policy.py',
)
PLATFORM_WILDCARD_EXECUTOR = (
    ROOT + '/platform-wildcard/renewal.json',
    'scripts/renew_platform_wildcard.py',
    'scripts/dns_platform_wildcard.sh',
    'scripts/verify_dns_configuration_revision.py',
)
PLATFORM_WILDCARD_SIGNER = ROOT + '/platform-wildcard/signer.json'
PLATFORM_WILDCARD_PREVIEW = ROOT + '/platform-wildcard/readers-preview.json'
PLATFORM_WILDCARD_ACTIVE = ROOT + '/platform-wildcard/readers-active.json'
DECLARATIONS = {
    'control_plane_cpu': ROOT + '/control-plane-cpu/weight.json',
    'expansion': ROOT + '/postgres-volume-expansion/recovery.json',
    'protection': ROOT + '/control-plane-postgres/protection.json',
    'capacity_access': ROOT + '/postgres-capacity-observation/rbac.json',
    'k3s_agent_memory': ROOT + '/agent-memory/intent.json',
}
SSH = ROOT + '/managed-ssh/'
FIXED_NODE_RETENTION = ROOT + '/fixed-node-retention/'
SSH_IDENTITY_MAINTENANCE = SSH + 'identity-maintenance.json'
SSH_TRANSPORT_OPERATION = SSH + 'transport-operation.json'
FRONT_TRANSPORT_INTENT = ROOT + '/front-transport-transition/intent.json'
OBSERVABILITY = ROOT + '/observability/'
STORAGE_POLICY = ROOT + '/storage-policy/'
RUNNER_JOB_INPUTS = {
    'edge_placement': (ROOT + '/edge-placement/intent.json',),
    'managed_ssh_identity_maintenance': (
        SSH_IDENTITY_MAINTENANCE, 'scripts/run_ssh_identity_maintenance.py',
        'scripts/test_run_ssh_identity_maintenance.py', 'cmd/fugue-ssh-identity-maintenance/',
        'internal/sshmaintenance/',
    ),
    'managed_ssh_transport': (
        SSH_TRANSPORT_OPERATION, SSH + 'transport/', 'scripts/run_managed_ssh_transport.py',
        'scripts/select_managed_ssh_transport.py', 'scripts/observe_managed_ssh_front.py',
        'cmd/fugue-ssh-probe/',
    ),
    'fixed_node_retention': (
        FIXED_NODE_RETENTION, 'scripts/reconcile_fixed_node_retention.py',
        'scripts/test_reconcile_fixed_node_retention.py',
    ),
    'managed_ssh_front_stage': (
        SSH + 'front-stage.json',
    ),
    'managed_ssh_handoff_observation': (SSH + 'handoff-observation.json',),
    'managed_ssh_keyrings': (
        SSH + 'keys.json',
        'scripts/reconcile_managed_ssh_keys.py',
        'scripts/test_reconcile_managed_ssh_keys.py',
    ),
    'agent_edge_activation': (
        ROOT + '/agent-edge-policy/active.json',
        'scripts/activate_agent_edge_policy.py',
        'scripts/test_activate_agent_edge_policy.py',
        'cmd/fugue-agent-edge-keyring/',
    ),
    'agent_edge_shadow_policy': (
        ROOT + '/agent-edge-policy/shadow.json',
    ),
    'edge_offline_configuration': (
        ROOT + '/edge-offline/',
    ),
    'cell_member_enrollment': (
        ROOT + '/cell-member-enrollment/',
    ),
    'agent_edge_trust': (
        ROOT + '/agent-edge-trust/package.json',
        'scripts/reconcile_agent_edge_trust.py',
        'scripts/test_reconcile_agent_edge_trust.py',
        'cmd/fugue-agent-edge-keyring/',
        'internal/agentedge/keyring.go',
    ),
    'worker_standby_observation': (
        ROOT + '/worker-standby-observation/',
    ),
    'front_observation': (
        ROOT + '/front-observation/',
        'scripts/observe_front_candidate.py',
        'scripts/test_observe_front_candidate.py',
    ),
    'front_probe_transport': (FRONT_TRANSPORT_INTENT,),
    'app_tcp_transport': (
        ROOT + '/app-tcp-transport/listeners.json',
        'scripts/reconcile_app_tcp_transport.py',
    ),
    'compiler_input_storage': (STORAGE_POLICY + 'operation.json',),
    'external_controller_release': (
        ROOT + '/cnpg-controller/release.json', 'scripts/release_external_controller.py',
        'scripts/test_release_external_controller.py', 'scripts/baked_postgres_contract.py',
    ),
    'automation_shadow_writer_handoff': ('deploy/releases/automation-shadow-worker/writer-handoff.json',),
    'observability_configuration': (
        OBSERVABILITY, 'deploy/helm/fugue/files/fugue-traffic-publication-rules.yml',
        'deploy/helm/fugue/files/fugue-backup-freshness-rules.yml',
        'scripts/reconcile_prometheus_scrape_policy.py', 'scripts/stage_log_receiver_storage.sh',
        'scripts/stage_log_receiver_authority.sh', 'scripts/stage_log_receiver_canary.sh',
        'scripts/verify_log_receiver_baseline.sh', 'scripts/verify_log_handoff_preflight.py',
        'scripts/test_verify_log_handoff_preflight.py',
    ),
    'node_file_volume_fixture': (ROOT + '/node-file/volume-fixture.json',),
    'postgres_cold_synthetic': (ROOT + '/postgres-cold/synthetic.json',),
    'storage_policy': (
        STORAGE_POLICY, 'scripts/publish_storage_policy.py', 'scripts/test_publish_storage_policy.py',
        'scripts/artifact_content_storage.py', 'scripts/test_artifact_content_storage.py',
    ),
    'drain_observation_access': (
        ROOT + '/drain-observation/rbac.json',
    ),
    'diagnostics_configuration': (
        ROOT + '/diagnostics/catalog.json',
        'scripts/publish_diagnostic_catalog.py',
        'scripts/test_publish_diagnostic_catalog.py',
    ),
    'cluster_dns_reconcile': (
        ROOT + '/cluster-dns/config.json',
        'scripts/reconcile_cluster_dns.py',
        'scripts/test_reconcile_cluster_dns.py',
    ),
    'edge_workload_retire': (
        ROOT + '/edge-workload-retire/config.json',
        'scripts/retire_edge_workloads.py',
        'scripts/test_retire_edge_workloads.py',
        'scripts/resume_cell_worker.py',
        'scripts/test_resume_cell_worker.py',
    ),
}


def touches(changes, inputs):
    return any(path in changes if not path.endswith('/') else any(
        changed.startswith(path) and not changed.endswith('_test.go')
        for changed in changes) for path in inputs)


def git(*args):
    return subprocess.check_output(['git', *args], text=True)


def read(sha, path):
    return json.loads(git('show', sha + ':' + path))


def changed_paths(before, after):
    for sha in (before, after):
        if not re.fullmatch('[0-9a-f]{40}', sha) or sha == '0' * 40:
            raise ValueError('production maintenance requires exact push commit identities')
    git('merge-base', '--is-ancestor', before, after)
    diff = git('diff', '--name-status', '--no-renames', '-z', before, after).split('\0')
    return dict(zip(diff[1::2], diff[::2]))


def select(before, after):
    return select_changes(before, after, changed_paths(before, after))


def select_changes(before, after, changes):
    if changes.get(DECLARATIONS['control_plane_cpu']) == 'D':
        raise ValueError('restore control-plane CPU weight with an explicit declaration rather than deleting it')
    selected = {name: changes.get(path) == 'A' or
                (changes.get(path) == 'M' and read(before, path) != read(after, path))
                for name, path in DECLARATIONS.items()}
    for name, inputs in RUNNER_JOB_INPUTS.items():
        selected[name] = touches(changes, inputs)
    # The existing SSH jobs no-op when an operation is not present.
    for name in ('managed_ssh_identity_maintenance', 'managed_ssh_transport'):
        if selected[name]:
            selected[name] = bool(git('ls-tree', after, '--', RUNNER_JOB_INPUTS[name][0]).strip())
    selected['cleanup_observer'] = any(changes.get(OBSERVER + path) in {'A', 'M'}
                                      for path in ('kustomization.yaml', 'observe.py', 'observer.yaml', 'policy.json'))
    if changes.get(CLEANUP_EXECUTOR) == 'D':
        raise ValueError('switch the Longhorn executor to observe mode rather than removing its declaration')
    selected['cleanup_executor'] = (
        any(path in changes for path in CLEANUP_EXECUTOR_PATHS)
        and bool(git('ls-tree', after, '--', CLEANUP_EXECUTOR).strip())
    )
    selected['cnpg_retention'] = any(changes.get(path) in {'A', 'M'} for path in CNPG_RETENTION_EXECUTOR)
    selected['local_node_resources'] = any(changes.get(path) in {'A', 'M'} for path in LOCAL_NODE_RESOURCE_EXECUTOR)
    targets = ROOT + '/node-resource-policy/targets.json'
    if changes.get(targets) == 'M' and not any(p in changes for p in LOCAL_NODE_RESOURCE_EXECUTOR if p != targets):
        if updater_canary_nodes(read(before, targets), read(after, targets)):
            selected['local_node_resources'] = False
    if changes.get(PLATFORM_WILDCARD_ACTIVE) == 'D':
        raise ValueError('do not remove the independent ACME readers without an explicit successor')
    selected['platform_wildcard'] = (
        (any(changes.get(path) in {'A', 'M'} for path in PLATFORM_WILDCARD_EXECUTOR)
         or any(path in changes for path in (PLATFORM_WILDCARD_SIGNER, PLATFORM_WILDCARD_PREVIEW, PLATFORM_WILDCARD_ACTIVE)))
        and bool(git('ls-tree', after, '--', PLATFORM_WILDCARD_EXECUTOR[0]).strip())
    )
    requests = {path: status for path, status in changes.items() if path.startswith(REQUESTS)}
    if not requests:
        return selected
    parents = {str(PurePosixPath(path).parent) for path in requests}
    if len(parents) != 1:
        raise ValueError('add exactly one immutable snapshot request per push')
    request = parents.pop()
    if not re.fullmatch(re.escape(REQUESTS) + '[0-9a-f]{64}', request):
        raise ValueError('snapshot request directory must be the full declaration digest')
    review, approval = (request + '/' + file for file in ('review.json', 'approval.json'))
    if requests != {review: 'A', approval: 'A'} or git('log', '-1', '--full-history', '--format=%H', before, '--', request).strip():
        raise ValueError('snapshot requests are append-only and cannot replay a previously used digest')
    recovery = Recovery(None, read(after, review), read(after, approval), '/dev/null')
    if recovery.digest != PurePosixPath(request).name:
        raise ValueError('snapshot request directory does not bind the approved declaration')
    # Legacy approvals are historical evidence, not new execution requests.
    legacy = REVIEW + '/approval.json'
    for sha in git('log', '--full-history', '--diff-filter=AM', '--format=%H', before, '--', legacy).splitlines():
        if recovery.config['snapshotUID'] == read(sha, legacy)['snapshotUID']:
            raise ValueError('a legacy snapshot authorization cannot be replayed as a new request')
    return {**selected, 'snapshot_request': request}


if __name__ == '__main__':
    selected = select(*sys.argv[1:3])
    if sys.argv[3:] == ['--github-output']:
        with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
            for key, value in selected.items():
                output.write(key + '=' + (str(value).lower() if isinstance(value, bool) else value) + '\n')
            runner_jobs = [name for name in RUNNER_JOB_INPUTS if selected.get(name)]
            output.write('runner_jobs=' + json.dumps(runner_jobs, separators=(',', ':')) + '\n')
    elif not sys.argv[3:]:
        print(json.dumps(selected))
    else:
        raise SystemExit('expected BEFORE AFTER [--github-output]')
