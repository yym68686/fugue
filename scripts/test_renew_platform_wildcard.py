import base64
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import renew_platform_wildcard as renewal


def result(output=b"", code=0):
    return subprocess.CompletedProcess([], code, output, b"")


def declared():
    return {
        "schema": "fugue.platform-wildcard-renewal/v1",
        "domain": "example.org",
        "namespace": "system",
        "namespace_uid": "00000000-1111-2222-3333-444444444444",
        "api_service": "example-api",
        "api_service_uid": "00000000-1111-2222-3333-444444444445",
        "tls_secret": "example-tls",
        "tls_secret_uid": "00000000-1111-2222-3333-444444444446",
        "authorities": ["8.8.8.8", "8.8.4.4"],
        "edge_addresses": ["8.8.8.8", "8.8.4.4"],
        "probe_host": "api.example.org",
        "probe_path": "/healthz",
        "renew_before_days": 30,
    }


class RenewalTests(unittest.TestCase):
    def test_acme_shell_hook_runs_module_from_reviewed_checkout(self):
        checkout = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as work:
            hook = checkout / "scripts/dns_platform_wildcard.sh"
            result = subprocess.run(["bash", "-c", '. "$1"; dns_platform_wildcard_add fixture.test token',
                                     "test-hook", str(hook)], cwd=work,
                                    env={**os.environ, "FUGUE_WILDCARD_CHECKOUT": str(checkout),
                                         "FUGUE_WILDCARD_PYTHON": "python3",
                                         "FUGUE_WILDCARD_CONFIG": str(Path(work) / "does-not-exist.json")},
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            self.assertIn("Platform wildcard renewal failed on malformed or unavailable input", result.stderr)
            self.assertNotIn("No module named", result.stderr)

    def test_config_rejects_unbound_certificate_probe(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "renewal.json"
            path.write_text(json.dumps(declared()))
            self.assertEqual(renewal.config(path), declared())
            path.write_text(json.dumps({**declared(), "probe_host": "example.net"}))
            with self.assertRaises(renewal.RenewalError):
                renewal.config(path)

    def test_dns_requires_exact_authoritative_nontruncated_answer(self):
        name = "_acme-challenge.example.org"
        token = "A" * 43
        example = (f";; ->>HEADER<<- opcode: QUERY, status: NOERROR, id: 42\n"
                   f";; flags: qr aa; QUERY: 1, ANSWER: 1, AUTHORITY: 0, ADDITIONAL: 0\n"
                   f"\n;; ANSWER SECTION:\n{name}. 60 IN TXT \"{token}\"\n\n").encode()
        with patch.object(renewal, "capture", return_value=result(example)):
            self.assertEqual(renewal.query("8.8.8.8", name, "TXT", "tcp"), [f'"{token}"'])
        for changed in (example.replace(b"qr aa;", b"qr;"),
                        example.replace(b"qr aa;", b"qr aa tc;"),
                        example.replace(b"NOERROR", b"SERVFAIL"),
                        example.replace(b".example.org", b".example.net")):
            with patch.object(renewal, "capture", return_value=result(changed)):
                self.assertEqual(renewal.query("8.8.8.8", name, "TXT", "udp"), [])

    def test_hook_only_writes_and_cleans_up_exact_lease(self):
        token = "A" * 43
        name = "_acme-challenge.example.org"
        reply = {"challenge": {"id": "acme-unique-id", "zone": "example.org",
                               "name": name, "value": token}}
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(renewal, "request", return_value=reply) as request, \
                patch.object(renewal, "query", return_value=[f'"{token}"']) as query, \
                redirect_stdout(StringIO()):
            work = Path(tmp)
            with self.assertRaises(renewal.RenewalError):
                renewal.stage_challenge(declared(), 1234, work, "add", "_acme-challenge.other.org", token)
            request.assert_not_called()
            renewal.stage_challenge(declared(), 1234, work, "add", name, token)
            self.assertEqual(query.call_count, 4)
            self.assertEqual((work / token).read_text(), "acme-unique-id")
            renewal.stage_challenge(declared(), 1234, work, "remove", name, token)
            request.assert_called_with(1234, "DELETE", renewal.CHALLENGES + "/acme-unique-id")
            self.assertFalse((work / token).exists())

    def test_tls_secret_compare_and_swap_preserves_unrelated_annotations(self):
        cluster = renewal.Cluster(declared())
        revision = "1" * 40
        old = {"metadata": {"uid": declared()["tls_secret_uid"], "resourceVersion": "42",
                            "annotations": {"unrelated": "keep"}}}
        actual = {"data": {"tls.crt": base64.b64encode(b"cert").decode(),
                           "tls.key": base64.b64encode(b"key").decode()},
                  "metadata": {"annotations": {renewal.REVISION: revision}}}
        cluster.secret = Mock(return_value=actual)
        with patch.object(renewal, "capture", return_value=result()) as capture:
            cluster.publish(old, b"cert", b"key", revision)
            patch_data = json.loads(capture.call_args.kwargs["data"])
            self.assertEqual(patch_data[:2], [
                {"op": "test", "path": "/metadata/uid", "value": declared()["tls_secret_uid"]},
                {"op": "test", "path": "/metadata/resourceVersion", "value": "42"},
            ])
            self.assertEqual(patch_data[-1]["value"]["unrelated"], "keep")
            self.assertNotIn("key", " ".join(capture.call_args.args[0]))
        cluster.secret.return_value = {"data": {}, "metadata": {}}
        with patch.object(renewal, "capture", return_value=result(code=1)):
            with self.assertRaisesRegex(renewal.RenewalError, "compare-and-swap"):
                cluster.publish(old, b"cert", b"key", revision)

    def test_fresh_live_certificate_never_requests_ca(self):
        current = {"fingerprint": "existing", "fresh": True}
        old = {"data": {"tls.crt": "Y2VydA==", "tls.key": "a2V5"}}
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(renewal, "config", return_value=declared()), \
                patch.object(renewal, "Cluster") as cluster, \
                patch.object(renewal, "fence"), \
                patch.object(renewal, "certificate_info", return_value=current), \
                patch.object(renewal, "observe_https", return_value=[]), \
                patch.object(renewal, "serving", return_value=True), \
                patch.object(renewal, "verify_active_readers") as verify, \
                patch.object(renewal, "issue") as issue, \
                redirect_stdout(StringIO()):
            cluster.return_value.secret.return_value = old
            declaration = Path(tmp) / "renewal.json"
            active = declaration.with_name("readers-active.json")
            active.touch()
            renewal.renew(declaration, "1" * 40, Path(tmp))
            verify.assert_called_once()
            self.assertEqual(verify.call_args.args[:2], (active, declared()))
            verify.side_effect = renewal.RenewalError("selected reader drift")
            with self.assertRaisesRegex(renewal.RenewalError, "selected reader drift"):
                renewal.renew(declaration, "1" * 40, Path(tmp))
            issue.assert_not_called()
            cluster.return_value.publish.assert_not_called()

    def test_both_public_hosts_and_authorities_must_converge(self):
        detail = {**declared(), "additional_probes": [{"host": "console.example.org", "path": "/"}]}
        sample = [{"tls_matches": True, "http_status": 200}]
        with patch.object(renewal, "query", return_value=[detail["edge_addresses"][0]]) as query:
            self.assertTrue(renewal.serving(detail, "digest", observed=sample))
            self.assertEqual(query.call_count, 8)
            self.assertEqual({c.args[1] for c in query.call_args_list}, {"api.example.org", "console.example.org"})
        with patch.object(renewal, "query") as query:
            self.assertFalse(renewal.serving(detail, "digest", observed=[*sample, {"tls_matches": True, "http_status": 503}]))
            query.assert_not_called()

    def test_failed_authoritative_proof_cannot_update_certificate(self):
        old = {"data": {"tls.crt": "Y2VydA==", "tls.key": "a2V5"}}
        with patch.object(renewal, "config", return_value=declared()), \
                patch.object(renewal, "Cluster") as cluster, \
                patch.object(renewal, "fence"), \
                patch.object(renewal, "certificate_info", return_value=None), \
                patch.object(renewal, "request"), \
                patch.object(renewal, "issue", side_effect=renewal.RenewalError("missing authoritative TXT")):
            cluster.return_value.secret.return_value = old
            with self.assertRaisesRegex(renewal.RenewalError, "missing authoritative TXT"):
                renewal.renew(Path("declaration.json"), "1" * 40, Path("/not-used"))
            cluster.return_value.publish.assert_not_called()

    def test_signed_hook_keeps_other_values_and_observes_both_transports(self):
        name, first, second = "_acme-challenge.example.org", "A" * 43, "B" * 43
        with tempfile.TemporaryDirectory() as tmp, patch.object(renewal, "project_active") as publish, \
                patch.object(renewal, "query", return_value=[f'"{first}"', f'"{second}"']) as query, \
                redirect_stdout(StringIO()):
            state = Path(tmp)
            (state / first).touch()
            args = (state / "renewal.json", declared(), state, state / "signer", "verifier", "a" * 40)
            renewal.signed_challenge(*args, "add", name, second)
            self.assertEqual(publish.call_args.args[-1], [first, second])
            self.assertEqual(query.call_count, 4)
            self.assertEqual({call.args[3] for call in query.call_args_list}, {"udp", "tcp"})
            renewal.signed_challenge(*args, "remove", name, first)
            self.assertEqual(publish.call_args.args[-1], [second])
            self.assertEqual([p.name for p in state.iterdir()], [second])
            with self.assertRaises(renewal.RenewalError):
                renewal.signed_challenge(*args, "add", "_acme-challenge.other.org", second)


if __name__ == "__main__":
    unittest.main()
