import argparse
import atexit
from functools import lru_cache
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
import copy
import datetime
import ipaddress
import json
import os
from pathlib import Path
import re
import time
import urllib.parse

from scripts.bootstrap_cell_producer import authority_identity, digest, ensure_input, exact, selected
from scripts.configure_dynamic_quality import ConfigurationAPI, wait_verified_baseline
from scripts.observe_front_candidate import now
from scripts.publish_agent_edge_shadow import ArtifactHTTPError, canonical
from scripts.reconcile_agent_edge_trust import strict_json
from scripts.reconfigure_cell_producer import DIGEST, IDENTITY, validate_ref
from scripts.reconfigure_physical_dns import SCOPE, bounded_json, timestamp, validate_runtime_summary, verified_lkg

UID = r'[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}'
WORKER_TARGET_FIELDS = ('node_uid', 'service_uid', 'release_digest', 'worker_source_sha', 'worker_image_digest')


class OfflinePreviewIntentChanged(ValueError):
    """Complete snapshots span different business transaction content."""


def valid_worker_target(value):
    return (isinstance(value, dict) and set(value) == set(WORKER_TARGET_FIELDS)
            and all(isinstance(v, str) for v in value.values())
            and all(re.fullmatch(UID, value[k]) for k in ('node_uid', 'service_uid'))
            and value['node_uid'] != value['service_uid']
            and all(DIGEST.fullmatch(value[k]) for k in ('release_digest', 'worker_image_digest'))
            and re.fullmatch(r'[a-f0-9]{40}', value['worker_source_sha']) is not None)


def worker_target_observed(recovery, observation):
    target = recovery.get('worker_target')
    if target is None:
        return True
    if 'capacity' in recovery:
        capacity = observation.get('capacity')
        code = capacity.get('code') if isinstance(capacity, dict) else None
    else:
        expected = 'passive_forward_verified' if 'passive_since' in recovery else 'route_code_verified'
        if observation.get('last_result') != expected and not ('passive_since' in recovery and observation.get('trial') is True):
            return False
        code = observation.get('route_code')
    return isinstance(code, dict) and all(code.get('worker_release_digest' if key == 'release_digest' else key) == target[key]
                                          for key in WORKER_TARGET_FIELDS)


def holds(policy):
    result = policy.get('offline_edges', [])
    if not isinstance(result, list) or len(result) > 64:
        raise ValueError('bounded offline intent required')
    previous = ''
    enrollments = set()
    for hold in result:
        required = {'edge_id', 'edge_group_id', 'public_ipv4', 'reason'}
        if not isinstance(hold, dict) or not required <= set(hold) or set(hold) - required - {'expected_recovery_date', 'recovery', 'worker_enrollment', 'keep_hosted_route_tls'}:
            raise ValueError('complete offline endpoint identity required')
        if not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', hold['edge_id']) or hold['edge_id'] <= previous or not re.fullmatch(r'edge-group-[a-z0-9]+(?:-[a-z0-9]+)*', hold['edge_group_id']):
            raise ValueError('ordered unique offline endpoint identities required')
        address = ipaddress.IPv4Address(hold['public_ipv4'])
        if not address.is_global or str(address) != hold['public_ipv4'] or hold['reason'] not in {'quota_exhausted', 'maintenance', 'network_unavailable'}:
            raise ValueError('canonical public endpoint and typed reason required')
        if hold.get('expected_recovery_date'):
            datetime.date.fromisoformat(hold['expected_recovery_date'])
        if 'keep_hosted_route_tls' in hold and (type(hold['keep_hosted_route_tls']) is not bool or hold['keep_hosted_route_tls'] and (hold['reason'] != 'quota_exhausted' or 'recovery' not in hold)):
            raise ValueError('hosted route/TLS retention requires an explicit quota recovery hold')
        if isinstance(hold.get('recovery'), dict) and 'passive_since' in hold['recovery']:
            p = hold['recovery']
            required_policy = {'passive_since', 'success_threshold', 'failure_threshold'}
            if set(p) - {'worker_target', 'quota_reset'} != required_policy or not isinstance(p['passive_since'], str):
                raise ValueError('invalid passive recovery declaration')
            # Keep the artifact's strict field shapes and UTC wire format.
            # The producer validates civil time, bounds, signatures and eligibility.
            reset = p.get('quota_reset', {})
            if not isinstance(reset, dict):
                raise ValueError('quota reset requires an object')
            if 'quota_reset' in p:
                fields = set(reset)
                if fields not in ({'mode'}, {'mode', 'provider_public_key'},
                                  {'mode', 'provider_public_key', 'reset_at', 'provider_signature'},
                                  {'mode', 'reset_at'}, {'mode', 'monthly_day', 'time_zone'}):
                    raise ValueError('incomplete quota reset')
                if any(v is None or v == '' for v in reset.values()):
                    raise ValueError('empty quota reset field')
            for value in [p['passive_since']] + ([reset['reset_at']] if 'reset_at' in reset else []):
                if not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z', value):
                    raise ValueError('canonical UTC recovery time required')
            if 'worker_target' in p and not valid_worker_target(p['worker_target']):
                raise ValueError('invalid Worker identity')
        elif 'recovery' in hold:
            p = hold['recovery']
            numeric = {'probe_interval_seconds', 'probe_timeout_seconds', 'success_threshold', 'failure_threshold', 'freshness_seconds'}
            if not isinstance(p, dict) or not numeric | {'hostname', 'path'} <= set(p) or set(p) - numeric - {'hostname', 'path', 'capacity', 'worker_target'} or any(type(p[k]) is not int for k in numeric):
                raise ValueError('complete bounded recovery probe policy required')
            if not isinstance(p['hostname'], str) or len(p['hostname']) > 253 or '.' not in p['hostname'] or any(not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', label) for label in p['hostname'].split('.')):
                raise ValueError('canonical recovery probe hostname required')
            if not isinstance(p['path'], str) or not p['path'].startswith('/') or p['path'].startswith('//') or len(p['path']) > 1024 or any(c in p['path'] for c in ['?', '#', '\n', '\r']):
                raise ValueError('canonical recovery probe path required')
            single = isinstance(p.get('capacity'), dict) and p['capacity'].get('version') == 'edge-capacity-recovery-single-v3'
            thresholds = p['success_threshold'] == 1 and p['failure_threshold'] == 1 if single else 2 <= p['success_threshold'] <= 5 and 1 <= p['failure_threshold'] <= 3
            if not (300 <= p['probe_interval_seconds'] <= 3600 and 1 <= p['probe_timeout_seconds'] <= 5 and thresholds and max(600, 2*p['probe_interval_seconds']+p['probe_timeout_seconds']) <= p['freshness_seconds'] <= 10800):
                raise ValueError('recovery probe bounds invalid')
            if 'capacity' in p:
                validate_capacity_policy(p['capacity'], hold['edge_id'], p['freshness_seconds'])
            if 'worker_target' in p and not valid_worker_target(p['worker_target']):
                raise ValueError('offline Worker target requires exact physical ingress and immutable release identity')
        if 'worker_enrollment' in hold:
            e = hold['worker_enrollment']
            required = {'id', 'node_uid', 'service_account', 'daemonset_uids', 'pod_created_after'}
            uid = UID
            if 'recovery' not in hold or not isinstance(e, dict) or not required <= set(e) or set(e) - required - {'independent_deployment'} or any(not isinstance(e[k], str) for k in required-{'daemonset_uids'}) or not re.fullmatch(r'[a-f0-9]{32}', e['id']) or not re.fullmatch(uid, e['node_uid']) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', e['service_account']) or e['id'] in enrollments:
                raise ValueError('replacement Worker requires a unique enrollment and exact Node ownership')
            ds = e['daemonset_uids']
            target = hold['recovery'].get('worker_target')
            if target is not None and target['node_uid'] != e['node_uid']:
                raise ValueError('offline Worker target belongs to a different physical Node than its enrollment')
            if not isinstance(ds, list) or not 1 <= len(ds) <= 2 or any(not isinstance(v, str) or not re.fullmatch(uid, v) for v in ds) or ds != sorted(set(ds)):
                raise ValueError('ordered unique Worker workload UIDs required')
            created_after = datetime.datetime.strptime(e['pod_created_after'], '%Y-%m-%dT%H:%M:%SZ')
            if created_after.isoformat(timespec='seconds') + 'Z' != e['pod_created_after'] or created_after == datetime.datetime.min:
                raise ValueError('canonical Worker Pod cutoff required')
            if 'independent_deployment' in e:
                d = e['independent_deployment']
                image = r'[a-z0-9][a-z0-9._:-]*(/[a-z0-9][a-z0-9._-]*)+@sha256:[a-f0-9]{64}'
                if (not isinstance(d, dict) or set(d) != {'name', 'uid', 'edge_image', 'caddy_image'}
                        or not all(isinstance(v, str) for v in d.values())
                        or not re.fullmatch(uid, d['uid']) or d['uid'] in [e['node_uid'], *ds]
                        or len(d['name']) > 253 or any(not re.fullmatch(r'[a-z0-9]([a-z0-9-]*[a-z0-9])?', label) for label in d['name'].split('.'))
                        or any(not re.fullmatch(image, d[k]) or len(d[k]) > 512 for k in ('edge_image', 'caddy_image'))):
                    raise ValueError('independent Worker requires exact Deployment ownership and digest-pinned images')
            enrollments.add(e['id'])
        previous = hold['edge_id']
    if result:
        preview_recovery(result)
    return result


def validate_capacity_policy(p, edge_id, freshness):
    required = {'version', 'traffic_class', 'reference_edge_ids', 'minimum_bytes_per_second', 'max_elapsed_milliseconds', 'minimum_stable_seconds'}
    continuity = isinstance(p, dict) and p.get('version') == 'edge-capacity-recovery-continuity-v2'
    if continuity:
        required.add('retain_admission_seconds')
    if not isinstance(p, dict) or set(p) != required or p['version'] not in ['edge-capacity-recovery-v1', 'edge-capacity-recovery-continuity-v2', 'edge-capacity-recovery-single-v3'] or p['traffic_class'] != 'streaming':
        raise ValueError('explicit capacity recovery contract required')
    if continuity and (type(p['retain_admission_seconds']) is not int or not max(600, freshness) <= p['retain_admission_seconds'] <= 86400):
        raise ValueError('explicit bounded recovered admission retention required')
    ids = p['reference_edge_ids']
    if not isinstance(ids, list) or not 1 <= len(ids) <= 3 or any(not isinstance(i, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', i) or i == edge_id for i in ids) or len(set(ids)) != len(ids):
        raise ValueError('unique other physical capacity references required')
    single = p['version'] == 'edge-capacity-recovery-single-v3'
    for key, low, high in [('minimum_bytes_per_second', 65536, 16777216), ('max_elapsed_milliseconds', 1000, 15000), ('minimum_stable_seconds', 0 if single else 300, 0 if single else min(7200, freshness))]:
        if type(p[key]) is not int or not low <= p[key] <= high:
            raise ValueError('capacity recovery policy exceeds bound')


def validate(config):
    required = {'schema', 'generation', 'origin', 'producer_generation', 'precondition', 'projection_policy', 'baseline_mode'}
    if set(config) != required or not bounded_json(config) or config['schema'] != 'fugue.edge-offline-reconfiguration/v1' or type(config['generation']) is not int or not 1 <= config['generation'] <= 2**53-1 or config['baseline_mode'] not in {'declared', 'latest_verified_same_policy'}:
        raise ValueError('explicit bounded offline configuration required')
    origin = urllib.parse.urlsplit(config['origin'])
    if origin.scheme != 'https' or config['origin'] != 'https://' + str(origin.hostname) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]+[a-z0-9]', str(origin.hostname)):
        raise ValueError('canonical TLS API origin required')
    precondition = config['precondition']
    if set(precondition) != {'operation', 'previous_policy', 'serving_full', 'verification_evidence_hash'} or precondition['operation'] not in {'edge_offline', 'edge_maintenance_recovery'} or not DIGEST.fullmatch(precondition['verification_evidence_hash']):
        raise ValueError('fenced offline configuration precondition required')
    if precondition['operation'] == 'edge_maintenance_recovery' and config['baseline_mode'] != 'declared':
        raise ValueError('maintenance recovery must pin the exact verified full')
    for field in ['previous_policy', 'serving_full']:
        validate_ref(precondition[field])
    policy = config['projection_policy']
    if policy.get('schema_version') != 'fugue.platform.config/v1' or policy.get('scope') != 'global' or policy.get('publication_role') or policy.get('dns_placement_mode') != 'consumer_readiness' or not IDENTITY.fullmatch(policy.get('generation', '')) or not IDENTITY.fullmatch(config['producer_generation']):
        raise ValueError('global versioned consumer-readiness policy required')
    holds(policy)
    return config


def check_delta(previous, successor):
    before = {hold['edge_id']: hold for hold in holds(previous)}
    after = {hold['edge_id']: hold for hold in holds(successor)}
    changed = [edge for edge in before.keys() | after.keys() if before.get(edge) != after.get(edge)]
    old, new = copy.deepcopy(previous), copy.deepcopy(successor)
    if old.pop('generation') == new.pop('generation'):
        raise ValueError('offline input generation must advance')
    old.pop('offline_edges', None)
    new.pop('offline_edges', None)
    if len(changed) != 1 or old != new:
        raise ValueError('only one offline hold may change; all other constraints must remain identical')
    pending = copy.deepcopy(after.get(changed[0], {}))
    reset = pending.get('recovery', {}).get('quota_reset', {})
    if reset.pop('provider_signature', None):
        reset.pop('reset_at')
        if pending != before.get(changed[0]):
            raise ValueError('provider key must already be pinned to this exact quota hold')
    return changed[0]


@lru_cache(maxsize=1)
def _preview_binary():
    # Build once per process, outside the checkout. A preview never receives
    # publication credentials or a kubeconfig from the caller.
    directory = tempfile.TemporaryDirectory(prefix="fugue-offline-")
    atexit.register(directory.cleanup)
    binary = Path(directory.name) / "preview"
    build_env = {k: os.environ[k] for k in ("HOME", "PATH", "GOCACHE", "GOMODCACHE", "GOPATH", "GOROOT", "TMPDIR") if k in os.environ}
    subprocess.run(["go", "build", "-mod=readonly", "-buildvcs=false", "-o", str(binary), "./cmd/fugue-offline-preview"],
                   cwd=Path(__file__).resolve().parents[1], env=build_env, check=True, timeout=180)
    return binary


def preview_recovery(declarations, observations=(), captured_at=None):
    request = dict(holds=declarations, observations=observations)
    if captured_at is not None:
        request["captured_at"] = captured_at
    try:
        result = subprocess.run([str(_preview_binary())], input=json.dumps(request, allow_nan=False),
                                env={}, text=True, capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError("cannot run local platformproducer recovery preview") from exc
    if result.returncode:
        raise ValueError("offline recovery preview rejected input: " + result.stderr.strip()[:256])
    rows = json.loads(result.stdout)
    if [row["edge_id"] for row in rows] != [hold["edge_id"] for hold in declarations]:
        raise ValueError("offline recovery preview does not match the requested inventory")
    return rows


def validate_preview(previous, current, policy):
    if not previous.get('business_snapshot_revision') or not current.get('business_snapshot_revision') or not previous.get('intent') or not current.get('intent'):
        raise ValueError('offline preview lacks a complete business snapshot')
    if previous['intent'] != current['intent']:
        if previous['business_snapshot_revision'] != current['business_snapshot_revision']:
            raise OfflinePreviewIntentChanged('offline preview changed exact business intent across captures')
        raise ValueError('offline preview changed business intent at the same revision')
    old_policy, new_policy = copy.deepcopy(previous.get('policy', {})), copy.deepcopy(current.get('policy', {}))
    for compiled in [old_policy, new_policy]:
        compiled.pop('generation', None)
        for rule in compiled.get('dns_answer_rules', []):
            rule.pop('selection_mode', None)
            rule.pop('physical_order', None)
    if not old_policy or old_policy != new_policy:
        raise ValueError('offline preview changed unrelated constraints or DNS rule ownership')
    if any(issue not in previous.get('issues', []) for issue in current.get('issues', [])):
        raise ValueError('offline preview introduced a configuration issue')
    endpoints = current.get('runtime_snapshot', {}).get('dns_edge_endpoints', [])
    declarations = holds(policy)
    suspended = {hold['edge_id'] for hold in declarations}
    fact = current.get('runtime_snapshot', {}).get('facts', {}).get('offline_edge_recovery', {})
    recovered = fact.get('observations', [])
    if recovered:
        rows = preview_recovery(declarations, recovered, fact.get('captured_at'))
        by_id = {o['edge_id']: o for o in recovered}
        for hold, row in zip(declarations, rows):
            observation = by_id.get(hold['edge_id'])
            if row['ready'] is True and observation and worker_target_observed(hold['recovery'], observation):
                suspended.remove(hold['edge_id'])
    if not endpoints or len(endpoints) > 4096 or any(endpoint['edge_id'] in suspended for endpoint in endpoints):
        raise ValueError('offline preview failed to remove held candidates')
    return sorted(endpoint['edge_id'] for endpoint in endpoints)


def preview_evidence(previous, current):
    paths = []
    omitted = 0
    def compare(before, after, path):
        nonlocal omitted
        if before == after:
            return
        if isinstance(before, dict) and isinstance(after, dict):
            for key in sorted(before.keys() | after.keys()):
                compare(before.get(key), after.get(key), path + '/' + key)
        elif isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
            for index, pair in enumerate(zip(before, after)):
                compare(*pair, path + '/' + str(index))
        elif len(paths) < 256:
            paths.append(path[:512])
        else:
            omitted += 1
    for field in ['intent', 'policy', 'issues']:
        compare(previous.get(field), current.get(field), '/' + field)
    return {'before_revision': previous.get('business_snapshot_revision'), 'after_revision': current.get('business_snapshot_revision'),
            'before_intent_digest': digest(previous.get('intent')), 'after_intent_digest': digest(current.get('intent')),
            'changed_paths': paths, 'changed_paths_omitted': omitted}


def capture_preview_pair(api, previous_id, successor_id):
    path = '/v1/admin/platform-config/routes/project?producer_policy_artifact_id='
    # Each capture freezes business inputs before running the expensive live
    # projection. Start together to narrow the drift window, never interpret
    # two different views as the same business intent.
    with ThreadPoolExecutor(max_workers=2) as pool:
        before = pool.submit(api, 'GET', path + previous_id + '&view=runtime_summary')
        after = pool.submit(api, 'GET', path + successor_id + '&view=runtime_summary')
        return before.result(), after.result()


def preview_candidates(config, api, save, evidence, previous_id, successor_id):
    policy = config['projection_policy']
    attempts = 2 if config['baseline_mode'] == 'latest_verified_same_policy' else 1
    comparisons = []
    for attempt in range(attempts):
        evidence.update(phase='reading_preview_pair', preview_attempt=attempt + 1)
        save(evidence)
        before, after = capture_preview_pair(api, previous_id, successor_id)
        prior_summary, next_summary = validate_runtime_summary(before), validate_runtime_summary(after)
        comparison = preview_evidence(before, after)
        comparisons.append(comparison)
        evidence.update(phase='validating_previews', preview=comparison, preview_attempts=comparisons,
                        runtime_summaries={'before': prior_summary, 'after': next_summary})
        save(evidence)
        try:
            return validate_preview(before, after, policy)
        except OfflinePreviewIntentChanged:
            if attempt + 1 == attempts:
                raise
            # Never accept different intents or reuse half a pair. This retry
            # is read-only; declaration, artifacts and release CAS are unchanged.
            del before, after
    raise AssertionError('offline preview budget exhausted')


def publish(config, api, save):
    for attempt in range(3):
        try:
            return publish_once(config, api, save)
        except ArtifactHTTPError as error:
            if error.status != 409 or config.get('baseline_mode') != 'latest_verified_same_policy' or attempt == 2:
                raise
            # Preserve fencing: resolve a verified same-producer baseline and
            # validate all inputs/previews again before retrying a conflict.
            time.sleep(10)


def publication_baseline(config, api):
    pre = config["precondition"]
    if pre["operation"] != "edge_maintenance_recovery":
        return wait_verified_baseline(config, api)

    # Pin the live verified full. The store checks the original activation
    # and any intervening failed gray and verified rollback in its transaction.
    full = selected(api, "global", "full", "release_set")
    if authority_identity(full) != pre["serving_full"]:
        raise ValueError("maintenance recovery baseline changed")
    meta = full["artifact"]["metadata"]
    owner = meta["producer_policy_release_id"]
    if not owner or owner == pre["previous_policy"]["release_id"]:
        raise ValueError("maintenance removal is not pending")
    lkg = verified_lkg(full, owner, api)
    if lkg["verification_evidence_hash"] != pre["verification_evidence_hash"]:
        raise ValueError("maintenance recovery evidence changed")
    gray = selected(api, "global", "gray", "release_set").get("release")
    if gray and timestamp(gray["released_at"]) > timestamp(full["release"]["released_at"]):
        raise ValueError("newer gray release prevents maintenance recovery")
    source_id = meta["producer_dns_policy_id"]
    if not IDENTITY.fullmatch(source_id):
        raise ValueError("missing verified DNS input")
    old = api("GET", "/v1/admin/artifacts/" + source_id)["artifact"]
    expected = dict(config["projection_policy"], generation=old["generation"])
    if (old.get("id") != source_id or old.get("status") != "validated" or
            old.get("content_hash") != meta["producer_dns_policy_digest"] or
            not exact(old, "policy_snapshot", "global", expected)):
        raise ValueError("recovery must preserve the entire verified DNS policy")
    return config


def publish_once(config, api, save):
    validate(config)
    declaration = digest(config)
    config = publication_baseline(config, api)
    precondition = config['precondition']
    old = api('GET', '/v1/admin/artifacts/' + precondition['previous_policy']['artifact_id'])['artifact']
    previous = old['content']
    if old.get('content_hash') != precondition['previous_policy']['content_hash'] or not exact(old, 'policy_snapshot', SCOPE, previous) or previous.get('mode') != 'serving' or previous.get('target_scope') != 'global' or previous.get('publication_role') or previous.get('route_placement_transition'):
        raise ValueError('exact continuous global predecessor required')
    source = api('GET', '/v1/admin/artifacts/' + previous['dns_policy_artifact_id'])['artifact']
    if source.get('content_hash') != previous['dns_policy_digest'] or not exact(source, 'policy_snapshot', 'global', source['content']):
        raise ValueError('pinned source integrity mismatch')
    changed = check_delta(source['content'], config['projection_policy'])
    if precondition['operation'] == 'edge_maintenance_recovery':
        removed = {e['edge_id'] for e in holds(source['content'])}
        plain = [e for e in holds(config['projection_policy']) if e['edge_id'] == changed and
                 e['reason'] == 'maintenance' and 'recovery' not in e]
        if changed in removed or len(plain) != 1:
            raise ValueError('only a missing plain maintenance hold can be restored')
    current = selected(api, SCOPE, 'shadow')
    if authority_identity(current) != precondition['previous_policy'] and current.get('artifact', {}).get('generation') != config['producer_generation']:
        raise ValueError('producer changed')
    source = ensure_input(api, 'policy_snapshot', 'global', config['projection_policy'])
    successor = copy.deepcopy(previous)
    successor.update(generation=config['producer_generation'], dns_policy_artifact_id=source['id'], dns_policy_digest=source['content_hash'])
    if authority_identity(current) != precondition['previous_policy'] and not exact(current.get('artifact', {}), 'policy_snapshot', SCOPE, successor):
        raise ValueError('successor differs')
    artifact = ensure_input(api, 'policy_snapshot', SCOPE, successor)
    evidence = {'schema': config['schema'], 'declaration_digest': declaration, 'resolved_precondition': precondition, 'artifact_id': artifact['id'], 'changed_edge': changed,
                'offline_edges': holds(config['projection_policy']), 'producer_activated': False, 'routing_acceptance_complete': False, 'automatic_readmission': any(hold.get('recovery') for hold in holds(config['projection_policy'])),
                'preview_capture_mode': 'paired_read_only'}
    candidates = preview_candidates(config, api, save, evidence, old['id'], artifact['id'])
    config = publication_baseline(config, api)
    precondition = config['precondition']
    evidence.update(phase='publishing_producer', resolved_precondition=precondition, candidate_edge_ids=candidates)
    save(evidence)
    key = 'producer-reconfiguration/' + digest({'artifact_id': artifact['id'], 'content_hash': artifact['content_hash'], 'precondition': precondition})
    api('POST', '/v1/admin/artifacts/' + artifact['id'] + '/release', {'release_channel': 'shadow', 'producer_reconfiguration': precondition, 'idempotency_key': key, 'reason': 'Declarative endpoint maintenance with unchanged routes, proof requirements and positive LKG'})
    current = selected(api, SCOPE, 'shadow')
    if not exact(current.get('artifact', {}), 'policy_snapshot', SCOPE, successor):
        raise ValueError('producer activation not confirmed')
    evidence.update(phase='producer_published', producer_activated=True, authority=authority_identity(current), completed_at=now().isoformat())
    save(evidence)
    return evidence


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('declaration')
    parser.add_argument('--validate-only', action='store_true')
    parser.add_argument('--evidence', type=Path)
    args = parser.parse_args()
    raw = Path(args.declaration).read_bytes()
    if len(raw) > 1 << 20:
        raise ValueError('offline declaration exceeds bound')
    config = validate(strict_json(raw))
    if args.validate_only:
        print(canonical({'valid': True, 'declaration_digest': digest(config)}))
        return
    token = os.environ.pop('FUGUE_API_KEY', '')
    if not token or not args.evidence:
        raise ValueError('configuration credential and evidence path required')
    def save(value):
        args.evidence.touch(mode=0o600, exist_ok=True)
        args.evidence.chmod(0o600)
        args.evidence.write_text(canonical(value) + '\n')
    print(canonical(publish(config, ConfigurationAPI(config['origin'], token, response_limit=128 << 20, timeout=120), save)))


if __name__ == '__main__':
    main()
