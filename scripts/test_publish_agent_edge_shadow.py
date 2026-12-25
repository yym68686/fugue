import copy
import io
import json
import socket
import ssl
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

from scripts import publish_agent_edge_shadow as policy


def fixture():
    return {"apiVersion": "configuration.fugue.dev/v1", "kind": "AgentEdgeShadowPolicy", "origin": "https://api.example.test", "expectedPreviousGeneration": "", "policy": {"schema_version": "fugue.agent-edge-policy/v1", "scope": policy.SCOPE, "mode": "shadow", "origin": "https://api.example.test", "generation": "agent-shadow-one"}}


class FakeAPI:
    def __init__(self, config):
        self.config, self.artifacts = config, []
        self.shadow, self.full = {}, {}
        self.calls = []
        self.valid = True
        self.fail_release = False
        self.change_authority = False

    def __call__(self, method, path, body=None):
        self.calls.append((method, path, copy.deepcopy(body)))
        if path.endswith("channel=shadow"):
            return copy.deepcopy(self.shadow)
        if path.endswith("channel=full"):
            return copy.deepcopy(self.full)
        if method == "GET" and path.startswith("/v1/admin/artifacts?"):
            return {"artifacts": copy.deepcopy(self.artifacts)}
        if path == "/v1/admin/artifacts":
            artifact = dict(body, id="artifact-one", scope_key=policy.SCOPE, status="draft", content_hash=policy.digest(body["content"]))
            self.artifacts.append(artifact)
            return {"artifact": copy.deepcopy(artifact)}
        if path.endswith("/validate"):
            self.artifacts[0]["status"] = "validated" if self.valid else "invalid"
            if self.change_authority:
                self.shadow = {"artifact": {"generation": "concurrent-change"}, "release": {"id": "another"}}
            return {"pass": self.valid, "artifact": copy.deepcopy(self.artifacts[0])}
        if path.endswith("/release"):
            if self.fail_release:
                raise RuntimeError("simulated unavailable publisher")
            assert body["release_channel"] == "shadow"
            self.shadow = {"artifact": copy.deepcopy(self.artifacts[0]), "release": {"id": "release-one", "status": "active", "release_channel": "shadow", "fencing_token": 1}}
            return copy.deepcopy(self.shadow)
        raise AssertionError("unexpected API operation")


class ShadowPolicyTests(unittest.TestCase):
    def test_updater_readback_reconnects_once_without_replaying_the_operation(self):
        api = policy.API("https://api.example.test", "synthetic-key")
        calls = [io.BytesIO(b'{"task":{"id":"op"}}'), TimeoutError("sensitive detail"),
                 io.BytesIO(b'{"tasks":[{"id":"op"}]}')]
        with patch.object(api.opener, "open", side_effect=calls) as opened, \
                patch.object(policy.time, "sleep") as sleep, patch.object(policy.sys, "stderr", io.StringIO()) as log:
            created = api("POST", "/v1/node-update-tasks", dict(action="maintain"))
            result = api("GET", "/v1/node-update-tasks?task_id=op")
        self.assertEqual(result["tasks"], [created["task"]])
        requests = [call.args[0] for call in opened.call_args_list]
        self.assertEqual([req.get_method() for req in requests], ["POST", "GET", "GET"])
        self.assertEqual(requests[1].full_url, requests[2].full_url)
        self.assertEqual([call.kwargs["timeout"] for call in opened.call_args_list], [30, 14.5, 14.5])
        sleep.assert_called_once_with(1)
        error = json.loads(log.getvalue())
        self.assertEqual((error["phase"], error["reason"], error["next"]), ("before_response", "timeout", "read_again"))
        for private in ("synthetic-key", "task_id", "sensitive detail"):
            self.assertNotIn(private, log.getvalue())

    def test_registration_disconnect_and_temporary_dns_get_only_one_new_read(self):
        api = policy.API("https://api.example.test", "synthetic-key")
        errors = [ConnectionResetError(), urllib.error.URLError(socket.gaierror(socket.EAI_AGAIN, "temporary"))]
        with patch.object(api.opener, "open", side_effect=errors) as opened, \
                patch.object(policy.time, "sleep") as sleep, patch.object(policy.sys, "stderr", io.StringIO()) as log:
            with self.assertRaises(policy.ArtifactTransportError):
                api("GET", "/v1/node-updaters")
        self.assertEqual(opened.call_count, 2)
        sleep.assert_called_once_with(1)
        rows = [json.loads(line) for line in log.getvalue().splitlines()]
        self.assertEqual([(i["reason"], i["next"]) for i in rows],
                         [("disconnected", "read_again"), ("temporary_dns", "stop")])

    def test_no_replay_of_writes_bad_identity_http_response_or_ambiguous_input(self):
        api = policy.API("https://api.example.test", "synthetic-key")
        path = "/v1/node-update-tasks"
        cases = [("POST", path, {}, TimeoutError()), ("POST", path, None, TimeoutError()),
                 ("GET", path, {}, TimeoutError()), ("GET", path + "-other", None, TimeoutError()),
                 ("GET", path, None, urllib.error.URLError(ssl.SSLCertVerificationError())),
                 ("GET", path, None, ValueError("unknown")),
                 ("GET", path, None, urllib.error.HTTPError(api.origin, 503, "busy", {}, io.BytesIO()))]
        for method, url, body, failure in cases:
            with self.subTest(method=method, url=url, failure=failure), \
                    patch.object(api.opener, "open", side_effect=failure) as opened, \
                    patch.object(policy.time, "sleep") as sleep, patch.object(policy.sys, "stderr", io.StringIO()):
                with self.assertRaises((policy.ArtifactTransportError, policy.ArtifactHTTPError)):
                    api(method, url, body)
                self.assertEqual(opened.call_count, 1)
                sleep.assert_not_called()
        with patch.object(api.opener, "open", return_value=io.BytesIO(b"not JSON")) as opened:
            with self.assertRaises(json.JSONDecodeError):
                api("GET", path)
            self.assertEqual(opened.call_count, 1)

    def test_transport_failure_is_typed_and_never_discloses_credentials(self):
        api = policy.API("https://api.example.test", "synthetic-key")
        with patch.object(api.opener, "open", side_effect=TimeoutError("confidential-transport-detail")):
            with self.assertRaises(policy.ArtifactTransportError) as caught:
                api("GET", "/v1/fixture")
        self.assertIsInstance(caught.exception, RuntimeError)
        self.assertEqual(str(caught.exception), "artifact API transport unavailable")

    def test_http_failure_retains_only_status_and_closes_response(self):
        api = policy.API("https://api.example.test", "synthetic-key")
        body = io.BytesIO(b"confidential-response")
        error = urllib.error.HTTPError(api.origin, 503, "unavailable", {}, body)
        with patch.object(api.opener, "open", side_effect=error):
            with self.assertRaises(policy.ArtifactHTTPError) as caught:
                api("GET", "/v1/fixture")
        self.assertEqual(503, caught.exception.status)
        self.assertIsInstance(caught.exception, RuntimeError)
        self.assertNotIn("confidential-response", str(caught.exception))
        self.assertTrue(body.closed)

    def test_initial_shadow_lane_requires_an_explicit_configuration_change(self):
        workflow = Path(".github/workflows/ci.yml").read_text()
        lane = workflow.split("\n  agent_edge_shadow_policy:", 1)[1].split("\n  cell_trust_plan:", 1)[0]
        self.assertIn('if ! git diff --quiet "$base" HEAD -- "$config"; then', lane)
        self.assertNotIn('HEAD -- "$config" scripts/publish_agent_edge_shadow.py', lane)

    def test_publish_only_shadow_without_verification_or_full_mutations(self):
        config = policy.validate(fixture())
        api = FakeAPI(config)
        result = policy.publish(config, api)
        self.assertEqual(result["release"]["release_channel"], "shadow")
        self.assertFalse(any("verify-lkg" in path for _, path, _ in api.calls))
        before = len([c for c in api.calls if c[0] == "POST"])
        policy.publish(config, api)
        self.assertEqual(before, len([c for c in api.calls if c[0] == "POST"]))

    def test_failed_release_reuses_exact_validated_immutable_draft(self):
        config = fixture()
        api = FakeAPI(config)
        api.fail_release = True
        with self.assertRaises(RuntimeError):
            policy.publish(config, api)
        api.fail_release = False
        policy.publish(config, api)
        self.assertEqual(len(api.artifacts), 1)

    def test_rejects_full_authority_validation_failure_drift_and_concurrent_changes(self):
        for scenario in ["full exists", "invalid", "concurrent", "foreign predecessor", "same generation drift"]:
            with self.subTest(scenario=scenario):
                config, api = fixture(), FakeAPI(fixture())
                if scenario == "full exists":
                    api.full = {"artifact": {"id": "active-authority"}}
                if scenario == "invalid":
                    api.valid = False
                if scenario == "concurrent":
                    api.change_authority = True
                if scenario == "foreign predecessor":
                    api.shadow = {"artifact": {"generation": "foreign"}}
                if scenario == "same generation drift":
                    api.shadow = {"artifact": {"generation": config["policy"]["generation"], "content": {"mode": "active"}}}
                with self.assertRaises(ValueError):
                    policy.publish(config, api)
                self.assertFalse(any(path.endswith("/release") for _, path, _ in api.calls))

    def test_declaration_cannot_enable_active_or_foreign_origin(self):
        for scenario in ["active", "plaintext", "port", "foreign origin", "unknown field"]:
            config = fixture()
            if scenario == "active":
                config["policy"]["mode"] = "active"
            if scenario == "plaintext":
                config["origin"] = "http://api.example.test"
            if scenario == "port":
                config["origin"] += ":443"
            if scenario == "foreign origin":
                config["policy"]["origin"] = "https://foreign.example.test"
            if scenario == "unknown field":
                config["force"] = True
            with self.assertRaises(ValueError):
                policy.validate(config)


if __name__ == "__main__":
    unittest.main()
