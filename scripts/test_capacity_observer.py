import base64
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import socket
import ssl
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import urllib.error

spec = importlib.util.spec_from_file_location('capacity_observer', Path(__file__).with_name('observe_capacity_recovery.py'))
observer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(observer)


class Response(io.BytesIO):
    status = 200

    def __init__(self, body, headers=None):
        super().__init__(body)
        self.headers = headers if headers is not None else [('Content-Length', '1048576'), ('X-Fugue-Network-Attestation', base64.urlsafe_b64encode(b'{}').decode())]

    def getheaders(self):
        return self.headers


class CapacityObserverTest(unittest.TestCase):
    def test_truncated_claim_never_logs_partial_permits(self):
        from scripts import observe_capacity_recovery as observer

        error = observer.http.client.IncompleteRead(b'partial-permit', 100)
        with patch.object(observer, 'api_post', side_effect=error):
            receipt, code = observer.run('https://api.example.test', 'test-key')
        self.assertEqual(code, 1)
        self.assertEqual(receipt['reason'], 'response_truncated')
        self.assertNotIn('partial-permit', json.dumps(receipt))

    def test_watch_retries_after_transport_failure_without_replaying_a_claim(self):
        from scripts import observe_capacity_recovery as observer

        config = {'FUGUE_API_URL': 'https://api.example.test', 'FUGUE_API_KEY': 'test-key'}
        replies = [ConnectionResetError(), (None, {'status': 'no_due_capacity_round'})]
        with patch.dict(observer.os.environ, config), \
                patch.object(observer.sys, 'argv', ['observer', '--watch']), \
                patch.object(observer, 'api_post', side_effect=replies) as post, \
                patch.object(observer.time, 'sleep', side_effect=[None, KeyboardInterrupt]) as wait, \
                patch('sys.stdout', new_callable=io.StringIO) as output:
            with self.assertRaises(KeyboardInterrupt):
                observer.main()
        self.assertEqual([call.args for call in wait.call_args_list], [(30,), (30,)])
        self.assertEqual([call.args[2] for call in post.call_args_list], ['/v1/admin/edge-recovery/client-probes'] * 2)
        receipts = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([item['status'] for item in receipts], ['observation_failed', 'no_due_capacity_round'])
        self.assertFalse(any(item['submitted'] for item in receipts))

    def test_transport_failure_retains_safe_claim_stage_receipt(self):
        for error, reason in [(socket.gaierror(-5, 'private resolver detail'), 'dns_resolution_failed'), (ssl.SSLCertVerificationError(1, 'private certificate detail'), 'tls_certificate_verification_failed'), (TimeoutError('private network detail'), 'transport_timeout')]:
            with self.subTest(reason=reason), TemporaryDirectory() as directory:
                receipt = Path(directory) / 'observer.json'
                with patch.object(observer.urllib.request, 'build_opener') as opener, \
                        patch.object(observer.sys, 'argv', ['observer', '--report', str(receipt)]), \
                        patch.dict(observer.os.environ, {'FUGUE_API_URL': 'https://example.test', 'FUGUE_API_KEY': 'private-key'}), \
                        patch('builtins.print') as output:
                    opener.return_value.open.side_effect = urllib.error.URLError(error)
                    self.assertEqual(observer.main(), 1)
                    self.assertEqual(opener.return_value.open.call_count, 1)
                raw = receipt.read_text()
                self.assertNotIn('private', raw)
                evidence = json.loads(raw)
                self.assertEqual(evidence, json.loads(output.call_args.args[0]))
                self.assertEqual((evidence['status'], evidence['stage'], evidence['reason']), ('observation_failed', 'claim', reason))
                self.assertIs(evidence['submitted'], False)
                self.assertNotIn('outcomes', evidence)

    def test_submit_retains_only_measurement_summary_and_api_disposition(self):
        plan = {'round_id': 'round-1', 'permits': ['private-permit']}
        outcome = dict(attempt_id='attempt-1', http_status=200, failure='', bytes_received=1048576, started_at='start', completed_at='end', attestation='private-attestation')
        full_report = {'plan': plan, 'outcomes': [outcome]}
        for result, want_code, want_status in [({'accepted': True, 'recovery_result': 'capacity_below_policy', 'extra': 'private-extra'}, 0, 'report_accepted'), ({'accepted': False}, 1, 'observation_failed'), (urllib.error.HTTPError('https://example.test', 409, 'private-response', {}, io.BytesIO()), 1, 'observation_failed')]:
            with self.subTest(status=want_status), patch.object(observer, 'api_post') as post, \
                    patch.object(observer, 'measure_plan', return_value=full_report):
                post.side_effect = [(plan, None), result if isinstance(result, Exception) else (result, None)]
                evidence, code = observer.run('https://example.test', 'key')
                self.assertEqual(post.call_args.args[3], full_report)
                self.assertEqual((code, evidence['status'], evidence['stage']), (want_code, want_status, 'submit'))
                self.assertIs(evidence['submitted'], want_code == 0)
                self.assertNotIn('private', json.dumps(evidence))
                if want_code == 0:
                    self.assertEqual(evidence['result'], 'capacity_below_policy')
                elif isinstance(result, urllib.error.HTTPError):
                    self.assertEqual((evidence['reason'], evidence['http_status']), ('api_rejected', 409))

    def test_empty_response_distinguishes_blocked_and_not_due(self):
        for headers, want in [({}, {'status': 'no_due_capacity_round'}), ({'X-Fugue-Capacity-Recovery-Blocked': 'code_not_current'}, {'status': 'blocked_before_measurement', 'reason': 'code_not_current'})]:
            response = Response(b'')
            response.status, response.headers = 204, headers
            with patch.object(observer.urllib.request, 'build_opener') as opener:
                opener.return_value.open.return_value = response
                self.assertEqual(observer.api_post('https://example.test', 'test', '/probe'), (None, want))

    def test_exact_payload_and_full_failure_evidence(self):
        body = b'a' * 1048576
        permit = {'body_sha256': 'sha256:' + hashlib.sha256(body).hexdigest()}
        for scenario in ['valid', 'partial', 'changed', 'compressed', 'duplicate', 'rejected']:
            response = Response(body)
            if scenario == 'partial': response = Response(body[:-1])
            if scenario == 'changed': response = Response(b'b' * 1048576)
            if scenario == 'compressed': response.headers.append(('Content-Encoding', 'gzip'))
            if scenario == 'duplicate': response.headers.append(response.headers[-1])
            if scenario == 'rejected': response.status = 503
            result = dict(failure='', bytes_received=0)
            observer.receive(response, permit, result)
            self.assertEqual(result['failure'], {'valid': '', 'partial': 'body', 'changed': 'integrity'}.get(scenario, 'response'))
            if scenario == 'valid':
                self.assertEqual(result['bytes_received'], len(body))
                self.assertEqual(result['body_sha256'], permit['body_sha256'])


if __name__ == '__main__':
    unittest.main()
