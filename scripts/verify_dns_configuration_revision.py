"""Fence a DNS configuration against relevant workflow code, not unrelated jobs."""
import re
import subprocess
import sys

from scripts.select_dns_configuration import TRANSPORT_DECLARATION, TRANSPORT_EXECUTORS


TRANSPORT_FENCE_PATHS = sorted(TRANSPORT_EXECUTORS | {
    TRANSPORT_DECLARATION, 'deploy/environments/production/dns-observation/public.json',
    'scripts/select_dns_configuration.py', 'scripts/verify_dns_configuration_revision.py',
    'scripts/build_dns_observation_verifier.sh', 'cmd/fugue-dns-observe', 'cmd/fugue-dns-observation-verify',
    'scripts/verify_diagnostic_candidate.py',
    'scripts/test_verify_diagnostic_candidate.py',
    'scripts/prepare_passive_asn_comparison_issuer.py',
    'scripts/verify_observation_rollback_floor.py',
    'scripts/verify_observation_identity_standby.py',
    'scripts/verify_observation_writer_handoff.py',
    'scripts/verify_passive_asn_worker_binding.py',
    'scripts/deploy_passive_asn_enrollment.py',
    'deploy/releases/observation-identity',
    'internal/dnsserver', 'go.mod', 'go.sum',
})


def workflow_projection(raw, names):
    # This repository uses canonical two-space top-level job indentation. Fail
    # closed if any requested job is missing or duplicated; retain the complete
    # global workflow prefix and every byte of the selected jobs.
    matches = list(re.finditer(r'^  ([a-zA-Z_][a-zA-Z0-9_-]*):\s*$', raw, re.MULTILINE))
    jobs_start = re.search(r'^jobs:\s*$', raw, re.MULTILINE)
    if jobs_start is None:
        raise ValueError('workflow jobs block missing')
    matches = [match for match in matches if match.start() > jobs_start.start()]
    if not matches:
        raise ValueError('workflow job inventory missing')
    projection = [raw[:matches[0].start()]]
    for name in names:
        indices = [i for i, match in enumerate(matches) if match.group(1) == name]
        if len(indices) != 1:
            raise ValueError('DNS workflow job missing or duplicated: ' + name)
        i = indices[0]
        projection.append(raw[matches[i].start():matches[i + 1].start() if i + 1 < len(matches) else len(raw)])
    return projection


def main():
    before, after, lane = sys.argv[1:]
    names = ['dns_configuration_plan', 'dns_transport']
    if lane == 'slots':
        names.append('dns_slot_retirement')
    elif lane != 'transport':
        raise ValueError('unknown DNS configuration lane')
    workflow = '.github/workflows/ci.yml'
    sources = [subprocess.check_output(['git', 'show', revision + ':' + workflow], text=True) for revision in [before, after]]
    if workflow_projection(sources[0], names) != workflow_projection(sources[1], names):
        raise ValueError('DNS workflow execution or global authority changed')
    if subprocess.run(['git', 'diff', '--quiet', before, after, '--', *TRANSPORT_FENCE_PATHS]).returncode:
        raise ValueError('DNS transport declaration, verifier or execution code changed')


if __name__ == '__main__':
    main()
