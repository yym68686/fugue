import base64
import ipaddress
import json
import os
from pathlib import PurePosixPath
import re
import subprocess
import time
import urllib.parse

from scripts import reconcile_dns_transport as transport


def validate(config):
    recovery = config.get('recovery')
    fields = {'listener', 'node_uid', 'service_uid', 'old_pod_uid', 'candidate_pod_uid', 'candidate_image', 'origin', 'api_address'}
    if not isinstance(recovery, dict) or set(recovery) != fields:
        raise ValueError('complete explicit DNS recovery declaration required')
    matching = [listener for listener in config['listeners'] if listener['name'] == recovery['listener']]
    if len(matching) != 1 or matching[0]['targetPort'] != 53:
        raise ValueError('DNS recovery must select one declared DNS listener')
    for field in ['node_uid', 'service_uid', 'old_pod_uid', 'candidate_pod_uid']:
        if not isinstance(recovery[field], str) or not re.fullmatch(r'[a-f0-9-]{36}', recovery[field]):
            raise ValueError('DNS recovery requires exact Kubernetes identities')
    if recovery['old_pod_uid'] == recovery['candidate_pod_uid']:
        raise ValueError('DNS recovery requires distinct instances')
    if not re.fullmatch(r'[^\s@]+@sha256:[a-f0-9]{64}', recovery['candidate_image']):
        raise ValueError('DNS recovery requires an immutable candidate image')
    validate_api_origin(recovery)


def validate_api_origin(recovery):
    if not isinstance(recovery.get('origin'), str) or not isinstance(recovery.get('api_address'), str):
        raise ValueError('DNS recovery requires a pinned HTTPS API origin')
    origin = urllib.parse.urlsplit(recovery['origin'])
    if origin.scheme != 'https' or recovery['origin'] != 'https://' + str(origin.hostname) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]*', str(origin.hostname)):
        raise ValueError('DNS recovery requires an authenticated HTTPS API origin')
    address = ipaddress.ip_address(recovery['api_address'])
    if not address.is_global or str(address) != recovery['api_address']:
        raise ValueError('DNS recovery requires a canonical public API address')


def current_publication(config):
    return read_recovery_api(config['recovery'], '/v1/platform-state/artifacts/release_set?scope_key=global&channel=full')


def read_recovery_api(recovery, path):
    validate_api_origin(recovery)
    token = os.environ.get('FUGUE_API_KEY', '')
    if not token or any(character in token for character in '\r\n'):
        raise ValueError('DNS recovery API credential unavailable')
    host = urllib.parse.urlsplit(recovery['origin']).hostname
    headers = 'header = ' + json.dumps('Authorization: Bearer ' + token) + '\n'
    address = recovery['api_address']
    if ':' in address:
        address = '[' + address + ']'
    result = subprocess.run(['curl', '--disable', '--silent', '--show-error', '--fail', '--noproxy', '*', '--max-time', '15',
                             '--resolve', host + ':443:' + address, '--config', '-',
                             recovery['origin'] + path],
                            input=headers, text=True, capture_output=True, timeout=20)
    if result.returncode or len(result.stdout) > 16 << 20:
        raise ValueError('DNS recovery current publication unavailable')
    return json.loads(result.stdout)


def validate_publication(snapshot, publication):
    artifact, release = publication.get('artifact', {}), publication.get('release', {})
    assignment = snapshot['assignment']
    if (artifact.get('artifact_kind') != 'release_set' or artifact.get('scope_key') != 'global' or artifact.get('status') != 'validated' or
            artifact.get('id') != assignment['release_set_id'] or artifact.get('content_hash') != snapshot['parent_digest'] or
            release.get('artifact_id') != artifact.get('id') or release.get('artifact_kind') != 'release_set' or release.get('scope_key') != 'global' or
            release.get('id') != assignment['artifact_release_id'] or release.get('fencing_token') != assignment['fencing_token'] or
            release.get('status') != 'active' or release.get('release_channel') != 'full' or
            release.get('verification_state') != 'verified' or release.get('verified_lkg_generation') != artifact.get('generation')):
        raise ValueError('DNS recovery candidate does not match current verified full authority')


def candidate_request(candidate, config):
    """Read verification input without printing or persisting signing material."""
    pod = candidate['pod']
    containers = [container for container in pod['spec']['containers'] if container.get('image') == config['recovery']['candidate_image']]
    if len(containers) != 1 or pod['metadata']['uid'] != config['recovery']['candidate_pod_uid']:
        raise ValueError('DNS recovery candidate identity or image changed')
    container = containers[0]
    environment = {entry['name']: entry for entry in container.get('env', [])}
    if len(environment) != len(container.get('env', [])) or container.get('envFrom'):
        raise ValueError('DNS recovery candidate environment is ambiguous')
    def literal(name, default=''):
        entry = environment.get(name, {})
        if entry.get('valueFrom'):
            raise ValueError('DNS recovery requires explicit verification settings')
        return entry.get('value', default)
    def secret(name):
        entry = environment.get(name, {})
        reference = entry.get('valueFrom', {}).get('secretKeyRef')
        if not reference:
            if entry.get('value'):
                raise ValueError('DNS recovery refuses inline signing material')
            return ''
        observed = transport.read_json('get', 'secret', reference['name'], '-n', config['namespace'], '-o', 'json')
        encoded = observed.get('data', {}).get(reference['key'])
        if not encoded and reference.get('optional'):
            return ''
        if not encoded:
            raise ValueError('DNS recovery verification material unavailable')
        return base64.b64decode(encoded, validate=True).decode()
    cache = literal('FUGUE_DNS_CACHE_PATH')
    parsed = PurePosixPath(cache)
    if not parsed.is_absolute() or '..' in parsed.parts or str(parsed) != cache:
        raise ValueError('DNS recovery checkpoint path is not canonical')
    request = {'node_id': pod['spec']['nodeName'], 'group_id': literal('FUGUE_EDGE_GROUP_ID'), 'zone': literal('FUGUE_DNS_ZONE'),
               'scope': literal('FUGUE_PLATFORM_ARTIFACT_SCOPE', 'global'),
               'signing_key': secret('FUGUE_BUNDLE_SIGNING_KEY'), 'signing_key_id': literal('FUGUE_BUNDLE_SIGNING_KEY_ID'),
               'previous_key': secret('FUGUE_BUNDLE_SIGNING_PREVIOUS_KEY'), 'previous_key_id': literal('FUGUE_BUNDLE_SIGNING_PREVIOUS_KEY_ID'),
               'revoked_key_ids': [value.strip() for value in literal('FUGUE_BUNDLE_REVOKED_KEY_IDS').split(',') if value.strip()]}
    request['checkpoint'] = transport.read_json('exec', '-n', config['namespace'], pod['metadata']['name'], '-c', container['name'], '--', 'cat', cache + '.platform-serving.json')
    candidate['snapshot'] = transport.read_json('get', '--raw', candidate['snapshot_path'])
    request['snapshot'] = candidate['snapshot']
    return request


class DNSObservationRejected(ValueError):
    def __init__(self, category):
        self.category = category
        super().__init__('DNS recovery observation failed cryptographic or readiness verification: ' + category)


def verify_candidate(candidate, config, verifier=None, *, ordinary_handoff=False):
    _verify_observation(candidate, config, verifier, [], '{"verified":true}', ordinary_handoff=ordinary_handoff)


def verify_unready_predecessor(candidate, config, verifier=None):
    """Authenticate an unready observation; it cannot substitute for verify_candidate."""
    _verify_observation(candidate, config, verifier, ['--verify-unready-predecessor'],
                        '{"verified_unready_predecessor":true,"authorizes_traffic":false}')


def verify_expired_predecessor(candidate, config, verifier=None):
    """Authenticate a fresh negative observation of an expired global checkpoint only."""
    _verify_observation(candidate, config, verifier, ['--verify-expired-predecessor'],
                        '{"verified_expired_predecessor":true,"authorizes_traffic":false}')


def _verify_observation(candidate, config, verifier, mode, expected, *, ordinary_handoff=False):
    verifier = observation_verifier(verifier)
    if ordinary_handoff and not mode:
        return verify_ordinary_backend(candidate, config, verifier, expected)
    request = candidate_request(candidate, config)
    try:
        verify_observation_input(request, verifier, mode, expected)
    except DNSObservationRejected as error:
        if mode or error.category != 'authority_mismatch':
            raise
        # A listener publishes the new in-memory observation before persisting
        # its signed checkpoint. Never retry trust, proof or readiness errors,
        # and never pass any facts from the rejected pair to the fresh check.
        from scripts.dns_transport_rollback_authority import utc_timestamp
        pod = candidate['pod']['metadata']
        def same_pod():
            actual = transport.read_json('get', 'pod', pod['name'], '-n', config['namespace'], '-o', 'json')
            return (transport.ready_pod(actual) and all(pod.get(k) and actual['metadata'].get(k) == pod[k]
                                                       for k in ('uid', 'resourceVersion')))
        if not same_pod():
            raise
        time.sleep(2)
        fresh = candidate_request(candidate, config)
        a, b = request['checkpoint'], fresh['checkpoint']
        old, new = request['snapshot'], fresh['snapshot']
        if (utc_timestamp(b['applied_at']) <= utc_timestamp(a['applied_at']) or
                {k:v for k,v in request.items() if k not in ('checkpoint','snapshot')} !=
                {k:v for k,v in fresh.items() if k not in ('checkpoint','snapshot')} or
                any(old.get(k) != new.get(k) for k in
                    ('node_id','edge_group_id','parent_digest','assignment','route_artifact_id',
                     'plan_digest','route_sources','checkpoint_valid_until'))):
            raise
        same_publication = ({k:v for k,v in a.items() if k not in ('signature','applied_at')} ==
                            {k:v for k,v in b.items() if k not in ('signature','applied_at')})
        if not same_publication:
            raise
        # Prove that changing ONLY the checkpoint resolves the original
        # rejection. Both snapshots and all their deadlines are untouched;
        # the standard verifier authenticates both pairs on its own clock.
        verify_observation_input({**request, 'checkpoint': b}, verifier, mode, expected)
        verify_observation_input(fresh, verifier, mode, expected)
        if not same_pod():
            raise


def verify_ordinary_backend(candidate, config, verifier, expected):
    # Ordinary handoff also compares BOTH fully verified backends, and then
    # matches them to a wire challenge and the exact Service CAS. On a
    # recognized disk/runtime read race, redo the complete verification
    # against a new pair, not a checkpoint spliced onto the preceding facts.
    pod = candidate['pod']['metadata']
    def same_pod():
        actual = transport.read_json('get', 'pod', pod['name'], '-n', config['namespace'], '-o', 'json')
        return transport.ready_pod(actual) and all(pod.get(k) and actual['metadata'].get(k) == pod[k]
                                                   for k in ('uid', 'resourceVersion'))

    retry = None
    for attempt in range(3):
        request = candidate_request(candidate, config)
        if retry is not None:
            previous, rejected = retry
            keys = lambda req: {k:v for k,v in req.items() if k not in ('checkpoint', 'snapshot')}
            try:
                if (keys(previous) != keys(request) or
                    not ordinary_checkpoint_at_least(previous['checkpoint'], request['checkpoint']) or
                    not ordinary_assignment_at_least(previous['snapshot']['assignment'], request['snapshot']['assignment'])):
                    raise rejected
            except (KeyError, TypeError, ValueError):
                raise rejected from None
        try:
            verify_observation_input(request, verifier, [], expected)
        except DNSObservationRejected as error:
            if error.category != 'authority_mismatch' or attempt == 2 or not ordinary_pair_in_transition(request):
                raise
            if not same_pod():
                raise
            retry = (request, error)
            time.sleep(2)
        else:
            if retry is not None and not same_pod():
                raise retry[1]
            return


def ordinary_checkpoint_at_least(old, new):
    from scripts.dns_transport_rollback_authority import utc_timestamp
    if utc_timestamp(new['applied_at']) < utc_timestamp(old['applied_at']):
        return False
    before, after = old['candidate'], new['candidate']
    if not ordinary_assignment_at_least(before['assignment'], after['assignment']):
        return False
    # Match the serving consumer's replay rule. Each lane owns its fence.
    # Only a newer signed release may cross lanes. The entire new pair must
    # still pass the verifier before this observation can be used.
    if before['assignment']['release_channel'] != after['assignment']['release_channel']:
        return utc_timestamp(after['release']['released_at']) > utc_timestamp(before['release']['released_at'])
    return True


def ordinary_assignment_at_least(old, new):
    if any(a.get('artifact_kind') != 'dns_answer_bundle' or a.get('scope_key') != 'global' or
           a.get('release_channel') not in ('gray', 'full') or type(a.get('fencing_token')) is not int or
           type(a.get('generation_sequence')) is not int or not a.get('artifact_release_id') or
           a['fencing_token'] <= 0 or a['generation_sequence'] <= 0 for a in (old, new)):
        return False
    if old == new:
        return True
    if old['artifact_release_id'] == new['artifact_release_id']:
        return False
    if old['release_channel'] == new['release_channel'] and new['fencing_token'] <= old['fencing_token']:
        return False
    # Gray and full are different assignments of the same compiled program.
    # The sequence is nondecreasing; equality is only a gray-to-full promotion.
    return (new['generation_sequence'] > old['generation_sequence'] or
            (old['generation_sequence'] == new['generation_sequence'] and
             old['release_channel'] == 'gray' and new['release_channel'] == 'full' and
             old.get('release_set_id') and old['release_set_id'] == new.get('release_set_id')))


def ordinary_pair_in_transition(request):
    import datetime
    from scripts.dns_transport_rollback_authority import utc_timestamp
    # The caller only reaches this after the verifier authenticated the disk
    # checkpoint. These structural checks can request a re-read, but never
    # authenticate the runtime snapshot or make it eligible for selection.
    try:
        disk, live = request['checkpoint'], request['snapshot']
        old, new = disk['candidate']['assignment'], live['assignment']
        if (disk['node_id'] != live['node_id'] or disk['group_id'] != live['edge_group_id'] or
            disk.get('route_sources') is not None or live.get('route_sources') is not None or
            not ordinary_assignment_at_least(old, new)):
            return False
        if old != new:
            return True
        if disk['parent']['content_hash'] != live['parent_digest']:
            return False
        seconds = disk['candidate']['artifact']['content']['policy']['max_stale_seconds']
        return (type(seconds) is int and 0 < seconds <= 86400 and
                utc_timestamp(live['checkpoint_valid_until']) >
                utc_timestamp(disk['applied_at']) + datetime.timedelta(seconds=seconds))
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def observation_verifier(verifier):
    if verifier is None:
        verifier = os.environ.get('FUGUE_DNS_OBSERVATION_VERIFIER', '')
    if not verifier or not os.path.isabs(verifier):
        raise ValueError('DNS recovery observation verifier unavailable')
    return verifier


def verify_observation_input(request, verifier, mode, expected):
    verifier = observation_verifier(verifier)
    try:
        result = subprocess.run([verifier, *mode], input=json.dumps(request), text=True, capture_output=True, timeout=30)
    except subprocess.TimeoutExpired:
        raise transport.ObservationUnavailable('DNS serving observation verification timed out') from None
    if result.returncode or result.stdout.strip() != expected:
        categories = {'invalid bounded DNS verification input': 'input',
                      'DNS observation checkpoint authentication failed': 'checkpoint_authentication',
                      'DNS observation artifact authentication failed': 'artifact_authentication',
                      'DNS observation authority or freshness mismatch': 'authority_or_freshness',
                      'DNS observation authority mismatch': 'authority_mismatch',
                      'DNS observation temporal ordering mismatch': 'temporal_ordering',
                      'DNS observation has expired': 'expired',
                      'DNS observation proof membership mismatch': 'proof_membership',
                      'DNS observation contains an invalid positive proof': 'positive_proof',
                      'DNS predecessor observation reports ready': 'predecessor_ready',
                      'DNS predecessor has complete record readiness': 'predecessor_ready',
                      'DNS observation lacks complete record readiness': 'record_readiness',
                      'DNS observation cannot materialize all declared answers': 'wire_materialization'}
        diagnostic = result.stderr.strip()
        role = None
        if mode == ['--verify-serving-pair']:
            prefix, sep, reason = diagnostic.partition(': ')
            if sep and prefix in ('candidate', 'fallback'):
                role, diagnostic = prefix, reason
        category = categories.get(diagnostic, 'verifier_failed')
        error = DNSObservationRejected(category)
        if role:
            error.backend_role = role
            error.add_note('refused listener signed pair: '+role)
        if category == 'record_readiness':
            # Only an observation, never an alternative to the verifier.
            # Do not emit the request: it also contains the verification keys.
            snapshot = (request[role] if role else request).get('snapshot')
            ready = snapshot.get('ready') if isinstance(snapshot, dict) else None
            error.add_note('snapshot ready at capture: ' +
                           ('yes' if ready is True else 'no' if ready is False else 'unknown'))
        raise error


def witness(config, listener, current, node):
    recovery = config['recovery']
    if node['metadata']['uid'] != recovery['node_uid'] or current['metadata']['uid'] != recovery['service_uid']:
        raise ValueError('DNS recovery node or Service identity changed')
    selector = ','.join(key + '=' + value for key, value in sorted(current['spec']['selector'].items()))
    pods = transport.read_json('get', 'pods', '-n', config['namespace'], '-l', selector, '-o', 'json')['items']
    previous = [pod for pod in pods if pod.get('spec', {}).get('nodeName') == node['metadata']['name']]
    if len(previous) != 1 or previous[0]['metadata']['uid'] != recovery['old_pod_uid'] or previous[0]['metadata'].get('deletionTimestamp'):
        raise ValueError('DNS recovery predecessor identity changed')
    if transport.ready_pod(previous[0]):
        raise ValueError('healthy DNS predecessor requires normal handoff')
    candidate = transport.handoff_backend(config['namespace'], listener['selector'], node['metadata']['name'], listener['targetPort'])
    verify_candidate(candidate, config)
    validate_publication(candidate['snapshot'], current_publication(config))
    current_pod = transport.read_json('get', 'pod', previous[0]['metadata']['name'], '-n', config['namespace'], '-o', 'json')
    next_pod = transport.read_json('get', 'pod', candidate['pod']['metadata']['name'], '-n', config['namespace'], '-o', 'json')
    for before, after in [(previous[0], current_pod), (candidate['pod'], next_pod)]:
        if before['metadata']['uid'] != after['metadata']['uid'] or before['metadata']['resourceVersion'] != after['metadata']['resourceVersion']:
            raise ValueError('DNS recovery observation changed during validation')
    snapshot = candidate['snapshot']
    return {'node_uid': node['metadata']['uid'], 'old_uid': previous[0]['metadata']['uid'], 'candidate_uid': candidate['pod']['metadata']['uid'],
            'assignment': snapshot['assignment'], 'parent_digest': snapshot['parent_digest'], 'plan_digest': snapshot['plan_digest'], 'recovery': True}
