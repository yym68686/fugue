import datetime
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from scripts.publish_node_resource_policy import API, TASK, publish, push_canary_nodes, updater_canary_nodes


class PublishNodePolicyTests(unittest.TestCase):
    def setUp(self):
        self.policy = json.loads(Path("deploy/environments/production/node-resource-policy/policy.json").read_text())
        self.now = datetime.datetime.now(datetime.timezone.utc).isoformat()

    def test_only_explicit_fresh_capable_targets_receive_policy(self):
        writes = []
        def api(method, path, body=None):
            if path == "/v1/node-updaters":
                return {"node_updaters": [{"id": "up-" + name, "cluster_node_name": name, "status": "active", "last_seen_at": self.now, "capabilities": [TASK]} for name in ("selected", "unselected")]}
            if method == "POST":
                writes.append(body)
                return {"task": {"id": "task-1"}}
            return {"tasks": [{"id": "task-1", "status": "completed"}]}
        result = publish(api, ["selected"], self.policy, apply=True)
        self.assertEqual(list(result), ["selected"])
        self.assertEqual(len(writes), 1)
        self.assertEqual(writes[0]["node_updater_id"], "up-selected")
        self.assertEqual(writes[0]["payload"]["dry_run"], "false")

    def test_standalone_excluded_without_suppressing_cluster_maintenance(self):
        writes = []
        detached = ["operate-edge-host", "heartbeat", "standalone-host"]

        def api(method, path, body=None):
            if path == "/v1/node-updaters":
                return {"node_updaters": [
                    {"id": name, "cluster_node_name": name, "status": "active",
                     "last_heartbeat_at": self.now, "capabilities": caps, "updater_version": version}
                    for name, caps, version in (("edge", detached, "v1"), ("cluster", [TASK], "v3"))]}
            if method == "POST":
                writes.append((body["node_updater_id"], body["type"]))
                return {"task": {"id": "task-1"}}
            self.assertTrue(path.startswith("/v1/node-update-tasks?"))
            return {"tasks": [{"id": "task-1", "status": "completed"}]}

        results = publish(api, ["edge", "cluster"], self.policy, apply=True, upgrade_updaters=True,
                          minimum_updater_version="v3")
        self.assertEqual(writes, [("cluster", TASK)])
        self.assertEqual(results["cluster"]["status"], "completed")
        self.assertEqual(results["edge"], {"status": "excluded", "reason": "standalone-host"})

        detached.append(TASK)
        with self.assertRaisesRegex(RuntimeError, "conflicting execution mode"):
            publish(api, ["edge"], self.policy, apply=True, upgrade_updaters=True)
        self.assertEqual(writes, [("cluster", TASK)])

    @patch("scripts.publish_node_resource_policy.time.sleep")
    def test_fence_while_task_pending_requires_actual_readback(self, sleep):
        calls = []
        def api(method, path, body=None):
            if path == "/v1/node-updaters":
                caps = ["heartbeat", "standalone-host", "operate-edge-host"] if calls else [TASK]
                return {"node_updaters": [{"id": "host", "cluster_node_name": "edge", "status": "active",
                                            "last_heartbeat_at": self.now, "capabilities": caps}]}
            if method == "POST":
                calls.append(body["type"])
                return {"task": {"id": "task-1"}}
            return {"tasks": [{"id": "task-1", "status": "pending"}]}

        with self.assertRaisesRegex(RuntimeError, "conflicting execution mode"):
            publish(api, ["edge"], self.policy, apply=True, wait_seconds=60)
        self.assertEqual(calls, [TASK])

    def test_missing_capability_or_stale_node_is_not_success(self):
        for stamp, capabilities in ((self.now, []), ("2000-01-01T00:00:00Z", [TASK])):
            def api(method, path, body=None):
                self.assertEqual(method, "GET")
                return {"node_updaters": [{"id": "up", "cluster_node_name": "selected", "status": "active", "last_seen_at": stamp, "capabilities": capabilities}]}
            with self.assertRaisesRegex(RuntimeError, "unverified"):
                publish(api, ["selected"], self.policy)

    def test_https_origin_required(self):
        for origin in ("http://example.test", "https://user:password@example.test", "https://example.test?key=secret"):
            with self.assertRaises(ValueError):
                API(origin, "fixture-token")

    def upgrade_api(self, current="v46", served="v47", capabilities=None):
        writes, polls = [], []
        def api(method, path, body=None):
            if path == "/v1/node-updaters":
                polls.append(True)
                version = served if len(polls) > 1 else current
                return {"node_updaters": [{"id": "up", "cluster_node_name": "selected", "status": "active", "last_seen_at": self.now, "updater_version": version, "capabilities": [TASK] if capabilities is None or len(polls) > 1 else capabilities}]}
            if path == "/install/node-updater.sh":
                return 'FUGUE_NODE_UPDATER_SCRIPT_VERSION="%s"\n%s' % (served, TASK)
            if method == "POST":
                writes.append(body)
                return {"task": {"id": "task-1"}}
            return {"tasks": [{"id": "task-1", "status": "completed"}]}
        return api, writes

    @patch("scripts.publish_node_resource_policy.time.sleep")
    def test_capable_old_updater_requires_fresh_version_observation(self, sleep):
        api, writes = self.upgrade_api()
        result = publish(api, ["selected"], self.policy, apply=True, wait_seconds=30, upgrade_updaters=True, minimum_updater_version="v47")
        self.assertEqual(list(result), ["selected"])
        self.assertEqual([w["type"] for w in writes].count("upgrade-node-updater"), 1)
        self.assertEqual([w["type"] for w in writes].count(TASK), 1)
        self.assertEqual(writes[1]["payload"]["target_version"], "v47")
        sleep.assert_called_once()

    def test_unavailable_new_code_does_not_block_configuration_write(self):
        api, writes = self.upgrade_api(served="v46")
        with self.assertRaisesRegex(RuntimeError, "unverified"):
            publish(api, ["selected"], self.policy, apply=True, upgrade_updaters=True, minimum_updater_version="v47")
        self.assertEqual([w["type"] for w in writes], [TASK])
        self.assertEqual(writes[0]["payload"]["dry_run"], "false")

    def test_policy_recovery_can_use_existing_executor(self):
        api, writes = self.upgrade_api()
        publish(api, ["selected"], self.policy, apply=True, minimum_updater_version="v47")
        self.assertEqual([w["type"] for w in writes], [TASK])

    def test_script_download_failure_preserves_policy_publication(self):
        base_api, writes = self.upgrade_api()
        def api(method, path, body=None):
            if path == "/install/node-updater.sh":
                raise RuntimeError("script unavailable")
            return base_api(method, path, body)
        with self.assertRaisesRegex(RuntimeError, "script unavailable"):
            publish(api, ["selected"], self.policy, apply=True, upgrade_updaters=True, minimum_updater_version="v47")
        self.assertEqual([w["type"] for w in writes], [TASK])

    def test_newer_version_is_not_downgraded(self):
        api, writes = self.upgrade_api(current="v48")
        publish(api, ["selected"], self.policy, upgrade_updaters=True, minimum_updater_version="v47")
        self.assertEqual([w["type"] for w in writes], [TASK])

    @patch("scripts.publish_node_resource_policy.time.sleep")
    def test_missing_capability_upgrades_before_policy(self, sleep):
        api, writes = self.upgrade_api(capabilities=[])
        publish(api, ["selected"], self.policy, wait_seconds=30, upgrade_updaters=True, minimum_updater_version="v47")
        self.assertEqual([w["type"] for w in writes], ["upgrade-node-updater", TASK])

    def test_invalid_minimum_rejected_before_any_api_call(self):
        def api(*args):
            self.fail("invalid intent must not access API")
        for version in ("v0", "v047", "latest", 47, "v47\n"):
            with self.assertRaisesRegex(ValueError, "minimum_updater_version"):
                publish(api, ["selected"], self.policy, minimum_updater_version=version)

    @patch("scripts.publish_node_resource_policy.time.sleep")
    def test_only_explicit_canary_requires_successor_updater(self, sleep):
        writes, observed = [], []
        def api(method, path, body=None):
            if path == "/v1/node-updaters":
                observed.append(1)
                return {"node_updaters": [{"id": node, "cluster_node_name": node, "status": "active", "last_seen_at": self.now, "updater_version": "v50" if node == "canary" and len(observed) > 1 else "v49", "capabilities": [TASK]} for node in ("canary", "steady")]}
            if path == "/install/node-updater.sh":
                return 'FUGUE_NODE_UPDATER_SCRIPT_VERSION="v50"\n' + TASK
            if method == "POST":
                writes.append(body)
                return {"task": {"id": "task-" + body["node_updater_id"]}}
            return {"tasks": [{"id": path.split("task_id=", 1)[1].split("&", 1)[0], "status": "completed"}]}
        result = publish(api, ["canary", "steady"], self.policy, apply=True, wait_seconds=30, upgrade_updaters=True, minimum_updater_version="v49", minimum_updater_version_by_node={"canary": "v50"})
        self.assertEqual(set(result), {"canary", "steady"})
        upgrades = [w for w in writes if w["type"] == "upgrade-node-updater"]
        self.assertEqual([(w["node_updater_id"], w["payload"]["target_version"]) for w in upgrades], [("canary", "v50")])
        sleep.assert_called_once()

    def test_canary_diff_and_schedule(self):
        old = dict(generation=1, nodes=["one", "two"], minimum_updater_version="v3",
                   minimum_updater_version_by_node={"one": "v4"})
        new = dict(old, generation=2, minimum_updater_version_by_node={"one": "v5"})
        self.assertEqual(updater_canary_nodes(old, new), ["one"])
        for change in (old, dict(new, nodes=["one"]), dict(new, minimum_updater_version="v4"),
                       dict(new, minimum_updater_version_by_node={}), dict(new, enabled=False)):
            self.assertIsNone(updater_canary_nodes(old, change))
        path = Path("policy/targets.json")
        with patch.dict("os.environ", EVENT_NAME="schedule"):
            self.assertIsNone(push_canary_nodes(path, new))
        with patch.dict("os.environ", EVENT_NAME="push", BASE_SHA="a"*40):
            with patch("subprocess.check_output", side_effect=["M\t"+str(path), json.dumps(old)]):
                self.assertEqual(push_canary_nodes(path, new), ["one"])
            with patch("subprocess.check_output", return_value="M\t"+str(path)+"\nM\tpolicy/policy.json"):
                self.assertIsNone(push_canary_nodes(path, new))

    def test_updater_canary_does_not_reapply_policy_to_unchanged_nodes(self):
        api, writes = self.upgrade_api(current="v48")
        result = publish(api, ["selected", "offline"], self.policy, apply=True, upgrade_updaters=True,
                         minimum_updater_version="v47", minimum_updater_version_by_node={"selected": "v48"},
                         canary_nodes=["selected"])
        self.assertEqual(set(result), {"selected"})
        self.assertEqual([w["type"] for w in writes], [TASK])

    def test_invalid_canary_rejected_before_any_api_call(self):
        def api(*args):
            self.fail("invalid canary must not access API")
        for overrides in ({"unselected": "v50"}, {"selected": "v48"}, {"selected": "latest"}, ["selected"]):
            with self.assertRaisesRegex(ValueError, "minimum_updater_version_by_node"):
                publish(api, ["selected"], self.policy, minimum_updater_version="v49", minimum_updater_version_by_node=overrides)
