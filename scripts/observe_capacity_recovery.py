"""Bounded public transfer observer, executed outside the serving cluster.

Input contains signed, single-use permits, never a signing key. The API validates
the complete report and executor attestations independently before admission.
"""
import base64
import argparse
import concurrent.futures
import datetime
import hashlib
import http.client
import json
import ipaddress
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


def stamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00', 'Z')


def receive(response, permit, result):
    result['http_status'] = response.status
    headers = response.getheaders()
    values = lambda name: [v for k, v in headers if k.lower() == name.lower()]
    attested = values('X-Fugue-Network-Attestation')
    if response.status != 200 or values('Content-Length') != ['1048576'] or values('Content-Encoding') or len(attested) != 1 or len(attested[0]) > 16384:
        result['failure'] = 'response'
        return
    try:
        result['attestation'] = json.loads(base64.urlsafe_b64decode(attested[0] + '=' * (-len(attested[0]) % 4)))
    except (ValueError, UnicodeError):
        result['failure'] = 'integrity'
        return
    started = time.monotonic()
    body = response.read(1048576)
    result['body_seconds'] = time.monotonic() - started
    result['bytes_received'] = len(body)
    result['body_sha256'] = 'sha256:' + hashlib.sha256(body).hexdigest()
    if len(body) != 1048576:
        result['failure'] = 'body'
    elif result['body_sha256'] != permit['body_sha256']:
        result['failure'] = 'integrity'


def measure(permit, deadline):
    result = dict(attempt_id=permit['attempt_id'], started_at=stamp(), body_seconds=0,
                  body_sha256='', bytes_received=0, failure='', http_status=0)
    raw, conn, timer = None, None, None
    stage = 'connect'
    try:
        remaining = min(deadline - time.time(), 5)
        if remaining <= 0:
            raise TimeoutError('observer deadline expired')
        raw = socket.create_connection((permit['address'], 443), timeout=remaining)
        def expire():
            try:
                (conn.sock if conn and conn.sock else raw).shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        timer = threading.Timer(max(0, deadline - time.time()), expire)
        timer.start()
        stage = 'tls'
        context = ssl.create_default_context()
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        conn = http.client.HTTPSConnection(permit['hostname'], timeout=remaining, context=context)
        conn.sock = context.wrap_socket(raw, server_hostname=permit['hostname'])
        conn.sock.settimeout(max(0.001, deadline - time.time()))
        stage = 'response'
        token = base64.urlsafe_b64encode(json.dumps(permit, separators=(',', ':')).encode()).decode().rstrip('=')
        conn.request('GET', permit['path'], headers={'Host': permit['hostname'], 'X-Fugue-Network-Probe': token,
                     'X-Fugue-Route-Probe': '1', 'Accept-Encoding': 'identity', 'Connection': 'close'})
        with conn.getresponse() as response:
            stage = 'body'
            receive(response, permit, result)
    except (OSError, ValueError, http.client.HTTPException):
        result['failure'] = stage
    finally:
        if timer:
            timer.cancel()
        if conn:
            conn.close()
        if raw:
            raw.close()
        result['completed_at'] = stamp()
    return result


def measure_plan(plan):
    if plan['schema'] != 'fugue.client-probe-plan/v1' or len(plan['permits']) != 2:
        raise ValueError('bounded paired plan required')
    for permit in plan['permits']:
        if not ipaddress.ip_address(permit['address']).is_global or permit['body_bytes'] != 1048576 or not permit['path'].startswith('/') or '\r' in permit['path'] or '\n' in permit['path']:
            raise ValueError('bounded public transfer required')
    deadline = time.time() + 8
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda permit: measure(permit, deadline), plan['permits']))
    return dict(schema='fugue.client-probe-report/v1', plan=plan, outcomes=outcomes)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def api_post(base, key, path, payload=None):
    parsed = urllib.parse.urlsplit(base)
    if parsed.scheme != 'https' or not parsed.netloc or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in ('', '/'):
        raise ValueError('HTTPS API origin required')
    body = None if payload is None else json.dumps(payload, separators=(',', ':')).encode()
    request = urllib.request.Request(base.rstrip('/') + path, data=body, method='POST',
                                     headers={'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'})
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=30) as response:
        if response.status == 204:
            blocked = response.headers.get('X-Fugue-Capacity-Recovery-Blocked')
            if blocked is None:
                return None, {'status': 'no_due_capacity_round'}
            if not re.fullmatch(r'[a-z_]{1,64}', blocked):
                raise ValueError('Invalid recovery preparation result')
            return None, {'status': 'blocked_before_measurement', 'reason': blocked}
        raw = response.read(131073)
        if len(raw) > 131072:
            raise ValueError('API response exceeds bound')
        return json.loads(raw), None


def failure_reason(error):
    if isinstance(error, urllib.error.HTTPError):
        return 'api_rejected'
    if isinstance(error, urllib.error.URLError):
        error = error.reason
    if isinstance(error, socket.gaierror):
        return 'dns_resolution_failed'
    if isinstance(error, ssl.SSLCertVerificationError):
        return 'tls_certificate_verification_failed'
    if isinstance(error, ssl.SSLError):
        return 'tls_handshake_failed'
    if isinstance(error, TimeoutError):
        return 'transport_timeout'
    if isinstance(error, http.client.IncompleteRead):
        return 'response_truncated'
    if isinstance(error, http.client.RemoteDisconnected):
        return 'remote_disconnected'
    if isinstance(error, ConnectionResetError):
        return 'connection_reset'
    if isinstance(error, (OSError, http.client.HTTPException)):
        return 'transport_unavailable'
    return 'invalid_protocol_data'


def run(base, key):
    evidence = {'schema': 'fugue.external-capacity-observation/v1', 'status': 'observation_failed',
                'stage': 'claim', 'started_at': stamp(), 'submitted': False}

    def finish(code):
        evidence['completed_at'] = stamp()
        return evidence, code

    try:
        plan, disposition = api_post(base, key, '/v1/admin/edge-recovery/client-probes')
        if plan is None:
            evidence.update(disposition)
            return finish(0)
        evidence['stage'] = 'measure'
        report = measure_plan(plan)
        # Signed permits and attestations are sent only to Fugue. The Actions
        # receipt is diagnostic, not a substitute for API admission evidence.
        evidence['round_id'] = plan['round_id']
        evidence['outcomes'] = [{k: outcome[k] for k in
                                 ('attempt_id', 'http_status', 'failure', 'bytes_received', 'started_at', 'completed_at')}
                                for outcome in report['outcomes']]
        evidence['stage'] = 'submit'
        result, disposition = api_post(base, key, '/v1/admin/edge-recovery/client-probes/report', report)
        if (disposition is not None or not isinstance(result, dict) or result.get('accepted') is not True or
                not isinstance(result.get('recovery_result'), str) or
                not re.fullmatch(r'[a-z_]{1,64}', result['recovery_result'])):
            raise ValueError('Capacity report returned no verification result')
    except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException) as error:
        evidence['reason'] = failure_reason(error)
        if isinstance(error, urllib.error.HTTPError):
            evidence['http_status'] = error.code
            error.close()
        return finish(1)

    # An accepted report can still be a negative/unknown capacity result.
    evidence.update(status='report_accepted', submitted=True, result=result['recovery_result'])
    return finish(0)


def verify_observer_namespace(namespace):
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}', namespace):
        raise ValueError('invalid observer network namespace')
    current = Path('/proc/self/ns/net')
    try:
        # The privileged unit preflight checks PID 1. DynamicUser can inspect only its own namespace.
        isolated = current.samefile(Path('/run/netns') / namespace)
    except OSError as exc:
        raise argparse.ArgumentTypeError('cannot verify observer network namespace') from exc
    if not isolated:
        raise ValueError('observer requires its declared isolated network namespace')
    return namespace


def has_default_route(routes):
    # /proc/net/route is scoped to the calling process's network namespace.
    for line in routes.splitlines()[1:]:
        fields = line.split()
        if len(fields) < 8 or fields[0] == 'lo' or fields[1] != '00000000' or fields[7] != '00000000':
            continue
        flags = int(fields[3], 16)
        if flags & 0x1 and not flags & 0x200:  # RTF_UP without RTF_REJECT
            return True
    return False


def observer_key(watch):
    if not watch:
        return os.environ.get('FUGUE_API_KEY')
    directory = os.environ.get('CREDENTIALS_DIRECTORY')
    if not directory or not Path(directory).is_absolute():
        return None
    try:
        with (Path(directory) / 'observer-key').open('rb') as credential:
            key = credential.read(4097).rstrip(b'\r\n')
    except OSError:
        return None
    if not re.fullmatch(rb'[!-~]{1,4096}', key):
        return None
    return key.decode('ascii')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path)
    parser.add_argument('--require-netns', type=verify_observer_namespace)
    parser.add_argument('--watch', action='store_true', help='poll the control plane for due recovery rounds')
    args = parser.parse_args()
    base, key = os.environ.get('FUGUE_API_URL'), observer_key(args.watch)
    if not base or not key:
        evidence, code = ({'schema': 'fugue.external-capacity-observation/v1', 'status': 'observation_failed',
                           'stage': 'configuration', 'reason': 'observer_not_configured', 'submitted': False,
                           'completed_at': stamp()}, 1)
    while True:
        if args.require_netns and not has_default_route(Path('/proc/net/route').read_text()):
            evidence = dict(schema='fugue.external-capacity-observation/v1', status='observation_failed',
                            stage='configuration', reason='missing_default_route', submitted=False,
                            completed_at=stamp())
            code = 1
        elif base and key:
            evidence, code = run(base, key)
        encoded = json.dumps(evidence, separators=(',', ':'))
        if args.report:
            args.report.write_text(encoded + '\n')
        print(encoded, flush=True)
        if not args.watch or not base or not key:
            return code
        time.sleep(30)


if __name__ == '__main__':
    raise SystemExit(main())
