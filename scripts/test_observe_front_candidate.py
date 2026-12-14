import copy
import json
import unittest
from unittest.mock import patch

from scripts import observe_front_candidate as front


def fixture():
    return {"schema": "fugue.front-observation/v1", "namespace": "test-system", "node": "node-a", "group": "cell-a", "legacySelector": {"slot": "old"}, "candidateSelector": {"slot": "new"}, "candidateSource": "a" * 40, "activationPath": "/state/activation.json", "probes": [{"host": "api.example.test", "path": "/"}, {"host": "web.example.test", "path": "/"}], "samples": 3, "intervalSeconds": 10}


class FrontObservationTests(unittest.TestCase):
    def test_read_only_exec_never_replaces_an_invalid_success(self):
        from types import SimpleNamespace
        args = ("-n", "test-system", "exec", "front", "-c", "edge-front", "--", "cat", "/state/activation.json")
        with patch.object(front.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="{")) as run:
            with self.assertRaises(ValueError):
                front.read(*args, activation_exec=True)
            run.assert_called_once()

    def test_socket_inventory_retries_only_transport_failures(self):
        from types import SimpleNamespace
        args = ("-n", "test-system", "exec", "worker", "-c", "caddy", "--", "cat", "/proc/net/tcp", "/proc/net/tcp6")
        failed = SimpleNamespace(returncode=1, stdout="partial")
        good = SimpleNamespace(returncode=0, stdout="two tables")
        with patch.object(front.subprocess, "run", side_effect=[failed, good]) as run, patch.object(front.time, "sleep"):
            self.assertEqual(front.read_text(*args, activation_exec=True, timeout=12), "two tables")
            self.assertEqual([call.kwargs["timeout"] for call in run.call_args_list], [12, 12])
            self.assertEqual([call.args[0] for call in run.call_args_list], [["kubectl", *args]] * 2)

    def test_activation_exec_prefers_spdy_without_changing_other_reads(self):
        from subprocess import TimeoutExpired
        from types import SimpleNamespace
        args = ("-n", "test-system", "exec", "front", "-c", "edge-front", "--", "cat", "/state/activation.json")
        valid = SimpleNamespace(returncode=0, stdout='{"generation":2}')
        with patch.object(front.subprocess, "run", side_effect=[TimeoutExpired("kubectl", 20), TimeoutExpired("kubectl", 20), valid]) as run, patch.object(front.time, "sleep"):
            self.assertEqual(front.read(*args, activation_exec=True), {"generation": 2})
            self.assertEqual([call.args[0] for call in run.call_args_list], [["kubectl", *args]] * 3)
            self.assertEqual([call.kwargs.get("env", {}).get("KUBECTL_REMOTE_COMMAND_WEBSOCKETS") for call in run.call_args_list], ["false", "false", None])

        with patch.object(front, "read", side_effect=[{"edge_group_id": "cell-a", "authority": "edge-control", "active_slot": "a", "generation": 2, "bundle_generation": "bundle", "worker_source_commit": "source", "worker_image_digest": "image"}, {"status": "ok", "active_slot": "a", "activation_generation": 1, "bundle_generation": "bundle", "worker_source_commit": "source", "worker_image_digest": "image", "route_authority": "edge-control"}]) as read, self.assertRaisesRegex(ValueError, "readiness differs from durable activation"):
            front.state(fixture(), {"metadata": {"name": "front"}})
        self.assertEqual(read.call_args_list[0].kwargs, {"activation_exec": True})
        self.assertFalse(read.call_args_list[1].kwargs)

    def test_read_retries_only_failed_transport_with_bounded_attempts(self):
        from types import SimpleNamespace
        failed = SimpleNamespace(returncode=1, stdout="")
        valid = SimpleNamespace(returncode=0, stdout='{"generation":2}')
        with patch.object(front.subprocess, "run", side_effect=[failed, valid]) as run, patch.object(front.time, "sleep"):
            self.assertEqual(front.read("get", "pod", "one"), {"generation": 2})
            self.assertEqual(run.call_count, 2)
        with patch.object(front.subprocess, "run", return_value=failed) as run, patch.object(front.time, "sleep"), self.assertRaises(ValueError):
            front.read("get", "pod", "one")
        self.assertEqual(run.call_count, 3)
        with patch.object(front.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="corrupt")) as run, self.assertRaises(ValueError):
            front.read("get", "pod", "one")
        self.assertEqual(run.call_count, 1)

    def test_declaration_is_explicit_bounded_and_cannot_name_same_front(self):
        config = fixture()
        front.validate(config)
        for key, value in [("samples", 0), ("samples", True), ("intervalSeconds", 600), ("candidateSource", "main"), ("candidateSelector", config["legacySelector"]), ("activationPath", "../state"), ("probes", [{"host": "api.example.test", "path": "/"}]), ("legacySelector", {"slot": "a,b"})]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                front.validate(dict(config, **{key: value}))

    def test_equivalence_does_not_grant_authority_and_rejects_changed_state(self):
        config = fixture()
        for bad in [None, "same pod", "publication", "activation", "wrong edge", "wrong group", "recreated"]:
            with self.subTest(bad=bad):
                calls = []
                def pod(config, selector, candidate):
                    count = len(calls)
                    calls.append(candidate)
                    uid = "new" if candidate and bad != "same pod" else "old"
                    if bad == "recreated" and count > 1 and candidate:
                        uid = "replacement"
                    return {"metadata": {"uid": uid}, "spec": {}, "status": {"podIP": "10.0.0.2" if candidate else "10.0.0.1", "containerStatuses": [{"imageID": "registry.example/front@sha256:" + "b" * 64}]}}
                def state(config, observed):
                    return {"generation": 1 if bad != "activation" or observed["metadata"]["uid"] == "old" else 2}
                def proof(address, *_):
                    return {"edge": "other" if bad == "wrong edge" else "node-a", "group": "other" if bad == "wrong group" else "cell-a", "version": address if bad == "publication" else "same"}
                with patch.object(front, "pod", side_effect=pod), patch.object(front, "state", side_effect=state), patch.object(front, "proof", side_effect=proof), patch.object(front.time, "sleep"):
                    if bad:
                        with self.assertRaises(ValueError):
                            front.observe(config)
                    else:
                        result = front.observe(config)
                        self.assertFalse(result["authorizes_traffic"])
                        self.assertEqual(len(result["observations"]), 3)

    def test_candidate_pod_cannot_claim_health_with_public_ports_or_writable_state(self):
        config = fixture()
        container = {"name": "edge-front", "env": [{"name": "FUGUE_EDGE_FRONT_EDGE_GROUP_ID", "value": "cell-a"}, {"name": "FUGUE_EDGE_FRONT_ACTIVE_SLOT_FILE", "value": "/state/activation.json"}, {"name": "FUGUE_EDGE_FRONT_REQUIRE_ACTIVATION_STATE", "value": "true"}], "ports": [{"containerPort": 443}], "volumeMounts": [{"readOnly": True}]}
        base = {"metadata": {"uid": "new", "namespace": "test-system", "annotations": {"fugue.pro/source-commit": "a" * 40}}, "spec": {"nodeName": "node-a", "automountServiceAccountToken": False, "containers": [container]}, "status": {"phase": "Running", "podIP": "10.0.0.2", "conditions": [{"type": "Ready", "status": "True"}], "containerStatuses": [{"name": "edge-front", "ready": True, "restartCount": 0, "imageID": "registry.example/front@sha256:" + "b" * 64}]}}
        for bad in [None, "host port", "host network", "writable", "restarted", "source", "api token"]:
            changed = copy.deepcopy(base)
            if bad == "host port": changed["spec"]["containers"][0]["ports"][0]["hostPort"] = 443
            if bad == "host network": changed["spec"]["hostNetwork"] = True
            if bad == "writable": changed["spec"]["containers"][0]["volumeMounts"][0]["readOnly"] = False
            if bad == "restarted": changed["status"]["containerStatuses"][0]["restartCount"] = 1
            if bad == "source": changed["metadata"]["annotations"]["fugue.pro/source-commit"] = "c" * 40
            if bad == "api token": changed["spec"]["automountServiceAccountToken"] = True
            with self.subTest(bad=bad), patch.object(front, "read", return_value={"items": [changed]}):
                if bad:
                    with self.assertRaises(ValueError): front.pod(config, config["candidateSelector"], True)
                else:
                    self.assertEqual(front.pod(config, config["candidateSelector"], True), base)

    def test_in_service_front_may_have_historical_restarts_but_only_read_local_activation(self):
        config = fixture()
        config["activationPath"] = "/var/lib/fugue-edge-front/activation.json"
        env = [{"name": "FUGUE_EDGE_FRONT_EDGE_GROUP_ID", "value": config["group"]}, {"name": "FUGUE_EDGE_FRONT_ACTIVE_SLOT_FILE", "value": config["activationPath"]}, {"name": "FUGUE_EDGE_FRONT_REQUIRE_ACTIVATION_STATE", "value": "true"}]
        runtime = {"containerID": "containerd://first", "restartCount": 3, "imageID": "front@sha256:" + "a" * 64}
        container = {"name": "edge-front", "env": env, "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}, "volumeMounts": [{"name": "activation", "mountPath": "/var/lib/fugue-edge-front", "readOnly": True}]}
        pod = {"metadata": {"uid": "new", "namespace": config["namespace"], "annotations": {"fugue.pro/source-commit": config["candidateSource"]}},
               "spec": {"nodeName": config["node"], "automountServiceAccountToken": False, "containers": [container], "volumes": [{"name": "activation", "hostPath": {"path": "/var/lib/fugue/edge-owned/cell-a/front", "type": "Directory"}}]},
               "status": {"phase": "Running", "podIP": "10.0.0.2", "conditions": [{"type": "Ready", "status": "True"}], "containerStatuses": [{**runtime, "name": "edge-front", "ready": True, "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}}}]}}
        with patch.object(front, "read", return_value={"items": [pod]}):
            with self.assertRaisesRegex(ValueError, "restart state"):
                front.pod(config, config["candidateSelector"], True)
            self.assertIs(front.pod(config, config["candidateSelector"], True, pinned_serving=True), pod)
        for fault in ("restarted_without_id", "sidecar", "wrong_directory", "writable", "host_pid"):
            with self.subTest(fault=fault):
                changed = copy.deepcopy(pod)
                if fault == "restarted_without_id": del changed["status"]["containerStatuses"][0]["containerID"]
                if fault == "sidecar": changed["spec"]["containers"].append({"name": "sidecar"})
                if fault == "wrong_directory": changed["spec"]["volumes"][0]["hostPath"]["path"] = "/var/lib"
                if fault == "writable": changed["spec"]["containers"][0]["volumeMounts"][0]["readOnly"] = False
                if fault == "host_pid": changed["spec"]["hostPID"] = True
                with patch.object(front, "read", return_value={"items": [changed]}), self.assertRaises(ValueError):
                    front.pod(config, config["candidateSelector"], True, pinned_serving=True)

    def test_in_service_front_rejects_restarts_with_the_same_pod_uid(self):
        config = fixture()
        proof = {"edge": config["node"], "group": config["group"]}
        for restart_at in (None, 2, 3):
            calls = []

            def pod(_, __, is_candidate, **kwargs):
                process = "original"
                if is_candidate:
                    self.assertTrue(kwargs["pinned_serving"])
                    calls.append(is_candidate)
                    if restart_at is not None and len(calls) >= restart_at:
                        process = "next"
                return {"metadata": {"uid": "new" if is_candidate else "old"}, "spec": {}, "status": {"podIP": "10.0.0.2", "containerStatuses": [{"name": "edge-front", "imageID": "registry.test/front@sha256:" + "a" * 64, "containerID": "containerd://" + process, "restartCount": 3 if process == "original" else 4, "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}}}]}}

            with self.subTest(restart_at=restart_at), patch.object(front, "pod", side_effect=pod), \
                    patch.object(front, "state", return_value={}), patch.object(front, "proof", return_value=proof), \
                    patch.object(front.time, "sleep"):
                if restart_at is None:
                    result = front.observe(config, pinned_serving=True)
                    self.assertEqual(result["candidate_runtime"]["containerID"], "containerd://original")
                else:
                    with self.assertRaisesRegex(ValueError, "process changed"):
                        front.observe(config, pinned_serving=True)


if __name__ == "__main__":
    unittest.main()
